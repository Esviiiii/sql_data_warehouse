"use client";

import { useState, type KeyboardEvent } from "react";
import Dropzone from "./Dropzone";
import KafkaUpload from "./KafkaUpload";
import StreamPanel from "./StreamPanel";

const TABS = [
  { id: "files", label: "File uploads" },
  { id: "kafka", label: "Kafka" },
] as const;

export default function UploadTabs() {
  const [tab, setTab] = useState<(typeof TABS)[number]["id"]>("files");

  function onTabKey(event: KeyboardEvent<HTMLButtonElement>) {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    const next = event.key === "Home" ? "files" : event.key === "End" ? "kafka" : tab === "files" ? "kafka" : "files";
    setTab(next);
    document.getElementById(`upload-tab-${next}`)?.focus();
  }

  return (
    <>
      <div role="tablist" aria-label="Upload source" className="mb-6 flex gap-1 border-b border-line">
        {TABS.map(({ id, label }) => (
          <button
            key={id}
            type="button"
            role="tab"
            id={`upload-tab-${id}`}
            aria-selected={tab === id}
            aria-controls={`upload-panel-${id}`}
            tabIndex={tab === id ? 0 : -1}
            onClick={() => setTab(id)}
            onKeyDown={onTabKey}
            className={`border-b-2 px-4 py-2.5 text-sm font-semibold focus-visible:outline-2 focus-visible:outline-signal ${tab === id ? "border-signal text-ink" : "border-transparent text-muted hover:text-ink"}`}
          >
            {label}
          </button>
        ))}
      </div>
      <div role="tabpanel" id="upload-panel-files" aria-labelledby="upload-tab-files" hidden={tab !== "files"}>
        <Dropzone />
      </div>
      <div role="tabpanel" id="upload-panel-kafka" aria-labelledby="upload-tab-kafka" hidden={tab !== "kafka"}>
        <KafkaUpload />
        <StreamPanel />
      </div>
    </>
  );
}
