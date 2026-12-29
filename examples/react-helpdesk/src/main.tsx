import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { AuthProvider } from "pbsync/react";
import { App } from "./App";
import { auth } from "./pbsync";
import "./style.css";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <AuthProvider auth={auth}>
      <App />
    </AuthProvider>
  </StrictMode>,
);
