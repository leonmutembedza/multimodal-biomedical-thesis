import Editor, { loader } from "@monaco-editor/react";
import * as monaco from "monaco-editor";
import EditorWorker from "monaco-editor/editor/editor.worker.js?worker";
import { useEffect, type ComponentProps } from "react";

self.MonacoEnvironment = { getWorker: () => new EditorWorker() };
loader.config({ monaco });

export default function WorkbookMonaco({ project, ...props }: ComponentProps<typeof Editor> & { project?: string }) {
  // Monaco keeps inactive tabs alive for undo. Release them when leaving the project.
  useEffect(() => () => {
    if (!project) return;
    for (const model of monaco.editor.getModels()) {
      if (model.uri.path.startsWith(`/projects/${project}/`)) model.dispose();
    }
  }, [project]);

  return <Editor {...props} theme={document.documentElement.classList.contains("dark") ? "vs-dark" : "light"} />;
}
