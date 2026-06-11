import React from "react";
import { useEffect, useState } from "react";

const StreamingData: React.FC = () => {
  const [data, setData] = useState("");

  useEffect(() => {
    const controller = new AbortController();

    async function processStream() {
      try {
        const response = await fetch("/api/data/stream", {
          signal: controller.signal,
        });

        // Ensure the network body stream reader is present
        if (!response.body) return;

        const reader = response.body.getReader();
        const decoder = new TextDecoder("utf-8");

        // Clear out placeholder data when the connection establishes
        setData("");

        // Continuous streaming loop
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;

          // Decode raw binary chunks into clean text characters
          const chunk = decoder.decode(value, { stream: true });

          // Append new incoming chunks directly to the UI view state
          setData((prev) => prev + chunk);
        }
      } catch (error: any) {
        if (error.name !== "AbortError") {
          console.error("Error reading data stream:", error);
        }
      }
    }

    processStream();

    // Clean up and disconnect network channels if the user leaves the page
    return () => controller.abort();
  }, []);

  return (
    <div
      style={{
        margin: "20px 0",
        padding: "20px",
        border: "1px solid #007acc",
        borderRadius: "8px",
        backgroundColor: "#f4f9ff",
      }}
    >
      <h2>Live Component Stream:</h2>
      <p style={{ whiteSpace: "pre-wrap", fontFamily: "monospace" }}>
        {data || "Waiting for incoming streaming chunks..."}
      </p>
    </div>
  );
};

export default StreamingData;
