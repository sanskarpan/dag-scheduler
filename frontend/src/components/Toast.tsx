import { useEffect, useState } from 'react';
import { create } from 'zustand';

type ToastLevel = 'success' | 'error' | 'info';

interface ToastMsg {
  id: number;
  msg: string;
  level: ToastLevel;
}

interface ToastStore {
  toasts: ToastMsg[];
  add: (msg: string, level?: ToastLevel) => void;
  remove: (id: number) => void;
}

let nextId = 1;

export const useToast = create<ToastStore>((set) => ({
  toasts: [],
  add: (msg, level = 'info') =>
    set((s) => ({ toasts: [...s.toasts, { id: nextId++, msg, level }] })),
  remove: (id) => set((s) => ({ toasts: s.toasts.filter((t) => t.id !== id) })),
}));

export function toast(msg: string, level: ToastLevel = 'info') {
  useToast.getState().add(msg, level);
}

const COLOURS: Record<ToastLevel, string> = {
  success: 'bg-emerald-700 border-emerald-500',
  error: 'bg-red-800 border-red-500',
  info: 'bg-slate-700 border-slate-500',
};

function ToastItem({ id, msg, level }: ToastMsg) {
  const remove = useToast((s) => s.remove);

  useEffect(() => {
    const t = setTimeout(() => remove(id), 4000);
    return () => clearTimeout(t);
  }, [id, remove]);

  return (
    <div
      className={`flex items-start gap-3 px-4 py-3 rounded border text-sm text-white shadow-lg ${COLOURS[level]}`}
      role="alert"
    >
      <span className="flex-1">{msg}</span>
      <button
        className="text-white/60 hover:text-white ml-2 leading-none"
        onClick={() => remove(id)}
        aria-label="dismiss"
      >
        ×
      </button>
    </div>
  );
}

export function ToastContainer() {
  const toasts = useToast((s) => s.toasts);
  // Use local state to force a re-render when toasts change (zustand already handles it)
  const [, forceRender] = useState(0);
  useEffect(() => { forceRender((n) => n + 1); }, [toasts]);

  if (toasts.length === 0) return null;

  return (
    <div className="fixed bottom-4 right-4 z-[100] flex flex-col gap-2 max-w-sm w-full pointer-events-none">
      {toasts.map((t) => (
        <div key={t.id} className="pointer-events-auto">
          <ToastItem {...t} />
        </div>
      ))}
    </div>
  );
}
