import { Component, type ReactNode } from 'react';
import { AlertTriangle, RefreshCw } from 'lucide-react';

interface Props {
  children: ReactNode;
  fallback?: ReactNode;
}

interface ErrorState {
  error: Error | null;
}

export class ErrorBoundary extends Component<Props, ErrorState> {
  constructor(props: Props) {
    super(props);
    this.state = { error: null };
  }

  static getDerivedStateFromError(error: Error): ErrorState {
    return { error };
  }

  override componentDidCatch(error: Error, info: { componentStack: string }) {
    console.error('[ErrorBoundary]', error, info.componentStack);
  }

  override render() {
    if (this.state.error) {
      return this.props.fallback ?? (
        <div style={{
          display: 'flex', flexDirection: 'column', alignItems: 'center', justifyContent: 'center',
          height: '100%', padding: 32, textAlign: 'center', gap: 14,
          background: 'var(--color-bg-base)',
        }}>
          <div style={{
            width: 44, height: 44, borderRadius: 8,
            border: '1px solid rgba(217,63,76,0.3)',
            background: 'rgba(217,63,76,0.06)',
            display: 'flex', alignItems: 'center', justifyContent: 'center',
          }}>
            <AlertTriangle size={20} color="#d93f4c" />
          </div>
          <div>
            <div style={{ fontSize: 14, fontWeight: 600, color: 'var(--color-text-primary)', marginBottom: 6 }}>
              Something went wrong
            </div>
            <pre style={{
              fontSize: 11, fontFamily: 'var(--font-mono)', color: 'var(--color-text-muted)',
              background: 'var(--color-bg-elevated)', border: '1px solid var(--color-border)',
              padding: '10px 14px', borderRadius: 4, maxWidth: 440, overflow: 'auto', textAlign: 'left',
            }}>
              {this.state.error.message}
            </pre>
          </div>
          <button
            onClick={() => this.setState({ error: null })}
            style={{
              display: 'flex', alignItems: 'center', gap: 6, padding: '7px 16px',
              borderRadius: 4, border: '1px solid var(--color-border)',
              background: 'var(--color-bg-elevated)', color: 'var(--color-text-secondary)',
              fontSize: 12, cursor: 'pointer', fontFamily: 'var(--font-sans)',
            }}
          >
            <RefreshCw size={12} /> Try again
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}
