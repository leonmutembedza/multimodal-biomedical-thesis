"""Compile declarative and Python task graphs without importing project code."""

import ast
import graphlib
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

Name = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,47}$")]


class Step(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    id: Name
    entrypoint: str = Field(pattern=r"^[A-Za-z_]\w*:[A-Za-z_]\w*$")
    runtime: Literal["python", "pyspark"] = "python"
    layer: Literal["bronze", "silver", "gold"]
    depends_on: list[Name] = []
    quality: list[Literal["non_empty"] | dict] = []
    compute_profile: Literal["spark_local", "spark_cluster"] | None = None
    retries: int = Field(default=0, ge=0, le=5)


def _options(node, name):
    for deco in node.decorator_list:
        if (
            isinstance(deco, ast.Call)
            and isinstance(deco.func, ast.Name)
            and deco.func.id == name
        ):
            if deco.args or any(k.arg is None for k in deco.keywords):
                raise ValueError(f"@{name} expects literal keyword arguments")
            return {k.arg: ast.literal_eval(k.value) for k in deco.keywords}
    return None


def _python_steps(trees):
    # A small grammar keeps the scheduler and the editor free of user imports.
    tasks, graphs = {}, []
    for module, tree in trees.items():
        for fn in tree.body:
            if not isinstance(fn, ast.FunctionDef):
                continue
            opts = _options(fn, "task")
            if opts is not None:
                if fn.name in tasks:
                    raise ValueError("Python task names must be unique")
                tasks[fn.name] = dict(
                    opts, id=fn.name, entrypoint=f"{module}:{fn.name}"
                )
            if _options(fn, "pipeline") is not None:
                graphs.append(fn)
    if len(graphs) != 1:
        raise ValueError("Define steps in pipeline.yaml or one @pipeline() graph")
    steps, bindings = [], {}
    for stmt in graphs[0].body:
        if (
            isinstance(stmt, ast.Assign)
            and len(stmt.targets) == 1
            and isinstance(stmt.targets[0], ast.Name)
        ):
            target = stmt.targets[0].id
        elif isinstance(stmt, ast.Expr):
            target = None
        else:
            raise ValueError("Use simple task calls or assignments in @pipeline()")
        call = stmt.value
        if not (
            isinstance(call, ast.Call)
            and isinstance(call.func, ast.Name)
            and call.func.id in tasks
            and not call.keywords
            and all(isinstance(a, ast.Name) and a.id in bindings for a in call.args)
        ):
            raise ValueError("Expected a @task call with earlier results as arguments")
        steps.append(
            dict(tasks[call.func.id], depends_on=[bindings[a.id] for a in call.args])
        )
        if target:
            bindings[target] = call.func.id
    return steps


def compile_steps(config, files):
    try:
        trees = {
            name[:-3]: ast.parse(source, filename=name)
            for name, source in files.items()
            if name.endswith(".py")
        }
        raw = config["steps"] if "steps" in config else _python_steps(trees)
        if not isinstance(raw, list) or not 1 <= len(raw) <= 100:
            raise ValueError("Expected 1–100 steps")
        steps = [Step.model_validate(item) for item in raw]
    except (SyntaxError, ValidationError, RecursionError, TypeError) as exc:
        raise ValueError(f"Invalid pipeline: {exc}") from exc
    by_id = {s.id: s for s in steps}
    if len(by_id) != len(steps):
        raise ValueError("Duplicate step id")
    for step in steps:
        for rule in step.quality:
            if rule == "non_empty":
                continue
            if len(rule) != 1:
                raise ValueError("Expected one quality rule per item")
            name, value = next(iter(rule.items()))
            if name in {"min_rows", "min_bytes"} and type(value) is int and value >= 0:
                continue
            if (
                name in {"not_null", "required_columns"}
                and isinstance(value, list)
                and value
                and all(isinstance(v, str) and v for v in value)
            ):
                continue
            raise ValueError(f"Invalid quality rule {name}")
        deps = step.depends_on
        if len(set(deps)) != len(deps) or set(deps) - by_id.keys():
            raise ValueError(f"{step.id}: duplicate or unknown dependency")
        if step.compute_profile and step.runtime != "pyspark":
            raise ValueError("Spark profiles require pyspark")
        module, fn = step.entrypoint.split(":")
        functions = [node for node in trees[module].body
                     if isinstance(node, ast.FunctionDef) and node.name == fn] if module in trees else []
        if not functions:
            raise ValueError(f"Missing function {step.entrypoint}")
        if all(isinstance(node, ast.Pass) or (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant))
               for node in functions[-1].body):
            raise ValueError(f"{step.id}: implement {step.entrypoint} and return the artifact written by ctx")
    try:
        order = graphlib.TopologicalSorter(
            {s.id: s.depends_on for s in steps}
        ).static_order()
        return [by_id[key].model_dump(exclude_none=True) for key in order]
    except graphlib.CycleError as exc:
        raise ValueError("Dependency cycle") from exc
