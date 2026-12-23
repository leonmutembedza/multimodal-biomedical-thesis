import { useLayoutEffect, useRef, useState, type MouseEvent } from "react";

type Actions = Record<string, (() => void) | undefined>;

export function useExplorerMenu() {
  const ref = useRef<HTMLDivElement>(null);
  const [menu, setMenu] = useState<{x: number; y: number; actions: Actions}>();
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el || !menu) return;
    el.showPopover();
    el.style.left = Math.max(0, Math.min(menu.x, innerWidth - el.offsetWidth)) + "px";
    el.style.top = Math.max(0, Math.min(menu.y, innerHeight - el.offsetHeight)) + "px";
    el.querySelector("button")?.focus();
  }, [menu]);
  function open(event: MouseEvent, actions: Actions) {
    event.preventDefault();
    event.stopPropagation();
    setMenu({x: event.clientX, y: event.clientY, actions});
  }
  const popup = menu && <div ref={ref} popover="manual" className="explorer-menu" role="menu">
    {Object.entries(menu.actions).map(([label, action]) => action &&
      <button key={label} type="button" role="menuitem" onClick={() => {
        ref.current?.hidePopover();
        action();
      }}>{label}</button>)}
  </div>;
  return {open, popup};
}

export function InlineName({label, value, submit, cancel}: {
  label: string; value: string; submit: (name:string)=>void; cancel: ()=>void;
}) {
  return <div className="explorer-row">
    <input autoFocus aria-label={label} defaultValue={value}
      onFocus={e => e.currentTarget.setSelectionRange(0, value.endsWith(".py") ? value.length - 3 : value.length)}
      onBlur={cancel} onKeyDown={e => {
        if (e.key === "Escape") cancel();
        if (e.key === "Enter" && e.currentTarget.value.trim()) submit(e.currentTarget.value.trim());
      }}/>
  </div>;
}
