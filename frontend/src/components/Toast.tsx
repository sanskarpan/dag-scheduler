import { useEffect, useState } from 'react';
import { create } from 'zustand';
import { CheckCircle, XCircle, Info, X } from 'lucide-react';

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

const TOAST_STYLES: Record<ToastLevel, { border: string; bg: string; color: string; Icon: React.ElementType }> = {
  success: { border: 'rgba(38,166,65,0.4)',  bg: 'rgba(38,166,65,0.08)',  color: '#52be80', Icon: CheckCircle },
  error:   { border: 'rgba(217,63,76,0.4)',  bg: 'rgba(217,63,76,0.08)',  color: '#f1948a', Icon: XCircle },
  info:    { border: 'var(--color-border)',   bg: 'var(--color-bg-elevated)', color: 'var(--color-text-secondary)', Icon: Info },
};

function ToastItem({ id, msg, level }: ToastMsg) {
  const remove = useToast((s) => s.remove);
  const s = TOAST_STYLES[level];

  useEffect(() => {
    const t = setTimeout(() => remove(id), 4000);
    return () => clearTimeout(t);
  }, [id, remove]);

  return (
    <div
      className="fade-up"
      role="alert"
      style={{
        display: 'flex', alignItems: 'flex-start', gap: 10,
        padding: '10px 14px', borderRadius: 5,
        border: `1px solid ${s.border}`, background: s.bg,
        boxShadow: '0 8px 24px rgba(0,0,0,0.4)',
      }}
    >
      <s.Icon size={14} color={s.color} style={{ flexShrink: 0, marginTop: 1 }} />
      <span style={{ flex: 1, fontSize: 12, color: 'var(--color-text-primary)', lineHeight: 1.5 }}>{msg}</span>
      <button
        onClick={() => remove(id)}
        aria-label="dismiss"
        style={{ background: 'none', border: 'none', cursor: 'pointer', color: 'var(--color-text-muted)', padding: 0, display: 'flex', alignItems: 'center', flexShrink: 0 }}
      >
        <X size={13} />
      </button>
    </div>
  );
}

export function ToastContainer() {
  const toasts = useToast((s) => s.toasts);
  const [, forceRender] = useState(0);
  useEffect(() => { forceRender((n) => n + 1); }, [toasts]);

  if (toasts.length === 0) return null;

  return (
    <div style={{
      position: 'fixed', bottom: 16, right: 16, zIndex: 100,
      display: 'flex', flexDirection: 'column', gap: 6,
      maxWidth: 340, width: '100%', pointerEvents: 'none',
    }}>
      {toasts.map((t) => (
        <div key={t.id} style={{ pointerEvents: 'auto' }}>
          <ToastItem {...t} />
        </div>
      ))}
    </div>
  );
}
