import React from "react";
import { createRoot } from "react-dom/client";
import LovableDashboard from "./lovable/routes/index";
import "./lovable/styles.css";

createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <LovableDashboard />
  </React.StrictMode>,
);
