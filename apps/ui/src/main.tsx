import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import "./styles.css";
import { App } from "./App";
import { ConsoleSessionGate } from "./state/session";
import { WiredProvider } from "./state/wired";

// retry off so error / notFound / noBundle states surface on the first response
// (deterministic, matching the pre-react-query hooks); no refetch-on-focus;
// 15s staleTime so tab switches reuse fresh cached responses without redundant
// network churn.
const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false, staleTime: 15_000 } },
});

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      {/* The gate provides the client store, one per signed-in identity, and
          sits outside WiredProvider (which fetches on mount and must not run
          before sign-in). */}
      <ConsoleSessionGate>
        <WiredProvider>
          <App />
        </WiredProvider>
      </ConsoleSessionGate>
    </QueryClientProvider>
  </StrictMode>,
);
