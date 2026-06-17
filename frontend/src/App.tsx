import { useEffect, useState } from "react";
// 1. Make sure to import the streaming component!
import StreamingData from "./StreamingData";
import { RedisStream } from './RedisStream'; 
import axios from "axios";

function App() {
  const [message, setMessage] = useState<string>("");
  const [health, setHealth] = useState<string>("");

  useEffect(() => {
    // 2. Fetch Backend Message
    axios
    .get("/api/hello")
    .then((res) => {
      const text = typeof res.data === "object" ? JSON.stringify(res.data) : res.data;
      setMessage(text);
    })
    .catch((err) => setMessage(`Error connecting to backend: ${String(err)}`));

    // 3. Fetch Backend Health Status
    axios
    .get("/api/health")
    .then((res) => {
      if (res.data && typeof res.data === "object" && "status" in res.data) {
        setHealth(String(res.data.status));
      } else if (typeof res.data === "object") {
        setHealth(JSON.stringify(res.data));
      } else {
        setHealth(String(res.data));
      }
    })
    .catch((err: any) => setHealth(`Backend unreachable: ${err.message}`));
  }, []);

  return (
    <div style={{ padding: "40px", fontFamily: "Arial, sans-serif" }}>
    <h1>BlazeStream Engine - UI Topology</h1>

    {/* 4. DROP THE COMPONENT HERE. It will manage its own fetch stream! */}
    <StreamingData />
    <hr/>
    <RedisStream />
    <hr/>

    <div style={{ margin: "20px 0", padding: "20px", border: "1px solid #ccc", borderRadius: "8px" }}>
    <h2>Backend Response:</h2>
    <p><strong>{message}</strong></p>
    </div>

    <div style={{ margin: "20px 0", padding: "20px", border: "1px solid #ccc", borderRadius: "8px" }}>
    <h2>Health Check:</h2>
    <p><strong>{health}</strong></p>
    </div>

    <p><em> Tech Stack: React + TypeScript + Spring Boot 3 + Apache Flink </em></p>
    </div>
  );
}

export default App;
