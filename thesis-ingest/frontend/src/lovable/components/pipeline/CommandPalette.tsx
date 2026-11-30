import { useEffect, useState } from "react";
import { CornerDownLeft, Search, X, type LucideIcon } from "lucide-react";

export type QuickAction = {
  group: string;
  label: string;
  hint: string;
  Icon: LucideIcon;
  run: () => void;
};

export function CommandPalette({
  actions,
  query,
  setQuery,
  onClose,
}: {
  actions: QuickAction[];
  query: string;
  setQuery: (value: string) => void;
  onClose: () => void;
}) {
  const [active, setActive] = useState(0);
  useEffect(() => setActive(0), [query]);

  const choose = (index: number) => {
    const action = actions[index];
    if (action) {
      action.run();
      onClose();
    }
  };

  const groups = [...new Set(actions.map((a) => a.group))];

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center bg-foreground/25 p-4 pt-20 backdrop-blur-[2px]"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <section
        role="dialog"
        aria-modal="true"
        aria-label="Quick actions"
        className="w-full max-w-lg overflow-hidden rounded-xl border border-border bg-card shadow-2xl"
      >
        <div className="flex items-center gap-2.5 border-b border-border px-3.5 py-2.5">
          <Search className="size-4 text-muted-foreground" />
          <input
            autoFocus
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "ArrowDown") {
                e.preventDefault();
                setActive((i) => (actions.length ? (i + 1) % actions.length : 0));
              }
              if (e.key === "ArrowUp") {
                e.preventDefault();
                setActive((i) => (actions.length ? (i - 1 + actions.length) % actions.length : 0));
              }
              if (e.key === "Enter") {
                e.preventDefault();
                choose(active);
              }
            }}
            placeholder="Jump to view or run an action…"
            className="flex-1 bg-transparent text-sm text-foreground outline-none placeholder:text-muted-foreground"
          />
          <kbd className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
            ESC
          </kbd>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close quick actions"
            className="rounded-md p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <X className="size-4" />
          </button>
        </div>

        <div className="max-h-80 overflow-y-auto p-2">
          {groups.map((group) => (
            <div key={group} className="mb-2 last:mb-0">
              <div className="px-2.5 py-1 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                {group}
              </div>
              {actions
                .map((action, index) => ({ action, index }))
                .filter(({ action }) => action.group === group)
                .map(({ action, index }) => {
                  const Icon = action.Icon;
                  const isSelected = active === index;
                  return (
                    <button
                      key={action.label}
                      type="button"
                      onMouseEnter={() => setActive(index)}
                      onClick={() => choose(index)}
                      className={`flex w-full items-center gap-3 rounded-lg px-2.5 py-2 text-left transition-colors ${
                        isSelected ? "bg-accent text-accent-foreground" : "text-foreground hover:bg-muted/60"
                      }`}
                    >
                      <Icon className="size-4 shrink-0 text-muted-foreground" />
                      <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-medium">{action.label}</div>
                        <div className="truncate text-xs text-muted-foreground">{action.hint}</div>
                      </div>
                      {isSelected && <CornerDownLeft className="size-3.5 text-muted-foreground" />}
                    </button>
                  );
                })}
            </div>
          ))}
          {!actions.length && (
            <div className="py-8 text-center text-sm text-muted-foreground">No matching actions</div>
          )}
        </div>
      </section>
    </div>
  );
}