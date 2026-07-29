import { Component, type ReactNode } from 'react';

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
        <div className="flex flex-col items-center justify-center h-full p-8 text-center gap-4">
          <div className="text-red-400 text-4xl">⚠</div>
          <h2 className="text-xl font-semibold text-slate-100">Something went wrong</h2>
          <pre className="text-sm text-slate-400 bg-slate-800 p-4 rounded max-w-lg overflow-auto text-left">
            {this.state.error.message}
          </pre>
          <button
            className="px-4 py-2 bg-blue-600 hover:bg-blue-500 text-white rounded text-sm"
            onClick={() => this.setState({ error: null })}
          >
            Try again
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}
