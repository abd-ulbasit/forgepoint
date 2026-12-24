// ============================================================================
// ENTRY POINT — provider composition.
// ============================================================================
// The provider order matters and encodes the app's dependencies:
//   QueryClientProvider  — server-state cache (used by every page)
//     BrowserRouter      — routing (AuthProvider reads location indirectly)
//       AuthProvider     — session state (gates routes, drives the topbar)
//         ToastProvider  — global notifications (mutations report here)
//           App          — routes
// React Query is configured with conservative defaults: no refetch-on-focus
// (avoids surprise reloads), one retry, and a 15s stale time so navigating back
// to a list doesn't refetch instantly.
//
// useTransitions={false}: React Router 7 wraps every navigation in
// React.startTransition by default, so it renders AFTER ordinary state updates.
// Logout does both (clear the session, then navigate to /login): with the
// default, ProtectedRoute re-rendered first, still on the old page, and sent the
// user to /login?from=<that page>, so the next person to sign in landed there.
// Turning it off keeps the order this app was written for (React Router 6).

import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter } from 'react-router-dom'
import './index.css'
import App from './App'
import { AuthProvider } from '@/auth/AuthContext'
import { ToastProvider } from '@/components/Toast'
import { ApiError } from '@/api/client'

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      refetchOnWindowFocus: false,
      staleTime: 15_000,
      // Don't retry auth/permission/not-found — they won't fix themselves and a
      // 401 has already triggered a redirect. Retry transient 5xx/network once.
      retry: (failureCount, error) => {
        if (error instanceof ApiError && [400, 401, 403, 404, 409].includes(error.status)) {
          return false
        }
        return failureCount < 1
      },
    },
  },
})

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <BrowserRouter useTransitions={false}>
        <AuthProvider>
          <ToastProvider>
            <App />
          </ToastProvider>
        </AuthProvider>
      </BrowserRouter>
    </QueryClientProvider>
  </StrictMode>,
)
