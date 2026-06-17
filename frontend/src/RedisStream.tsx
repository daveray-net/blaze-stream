import React, { useState, useEffect } from 'react';

// Explicit type layout matching your CandlestickPojo
export interface Candlestick {
    date: string;
    high: string;
    low: string;
    open: string;
    close: string;
    volume: string;
}

export const RedisStream: React.FC = () => {
    // Component states to hold data arrays and network states
    const [candles, setCandles] = useState<Candlestick[]>([]);
    const [latestCandle, setLatestCandle] = useState<Candlestick | null>(null);
    const [connected, setConnected] = useState<boolean>(false);

    useEffect(() => {
        const url = "http://localhost:8080/api/stream/market-data";
        console.log("Initializing EventSource context at: " + url);
        
        const eventSource = new EventSource(url);

        // Triggers smoothly when the HTTP stream connection is established
        eventSource.onopen = () => {
            setConnected(true);
            console.log("Successfully connected to Lettuce Redis stream.");
        };

        // Intercepts the raw JSON data string pushed by your Spring Controller
        eventSource.onmessage = (event) => {
            try {
                const jsonRecord: Candlestick = JSON.parse(event.data);
                console.log("Real-time Candlestick Ingested: ", jsonRecord);
                
                setLatestCandle(jsonRecord);
                // Appends new records to a list array while keeping the last 20 bars
                setCandles(prev => [jsonRecord, ...prev].slice(0, 20));
            } catch (err) {
                console.error("Failed to parse stream packet payload data: ", err);
            }
        };

        // Automatic retry logic if the backend container bounces or timeouts
        eventSource.onerror = (err) => {
            console.error("Streaming broker disconnected, retrying connection...", err);
            setConnected(false);
        };

        // Clean closure prevents browser thread socket leaks when navigating away
        return () => {
            console.log("Disconnecting active event source instance...");
            eventSource.close();
        };
    }, []);

    return (
        <div style={{ padding: '20px', border: '1px solid #ddd', borderRadius: '8px', background: '#fff' }}>
            <h2>
                Market Streaming Status: 
                <span style={{ color: connected ? '#2ecc71' : '#e74c3c', marginLeft: '10px' }}>
                    {connected ? 'CONNECTED' : 'DISCONNECTED'}
                </span>
            </h2>

            {latestCandle ? (
                <div style={{ marginBottom: '20px', padding: '15px', background: '#f8f9fa', borderRadius: '4px' }}>
                    <h4>Latest Tick Metrics</h4>
                    <p><strong>Time:</strong> {latestCandle.date} | <strong>Open:</strong> {latestCandle.open} | <strong>Close:</strong> {latestCandle.close}</p>
                    <p><strong>High:</strong> {latestCandle.high} | <strong>Low:</strong> {latestCandle.low} | <strong>Volume:</strong> {latestCandle.volume}</p>
                </div>
            ) : (
                <p>Waiting for Flink streaming execution pipeline rows...</p>
            )}

            <h4>Recent Candlestick Activity Log (Last 20 Bars)</h4>
            <div style={{ maxHeight: '200px', overflowY: 'auto', border: '1px solid #eee', padding: '10px' }}>
                {candles.map((candle, idx) => (
                    <div key={idx} style={{ fontSize: '12px', fontFamily: 'monospace', borderBottom: '1px solid #f1f1f1', padding: '4px 0' }}>
                        [{candle.date}] O:{candle.open} H:{candle.high} L:{candle.low} C:{candle.close} V:{candle.volume}
                    </div>
                ))}
            </div>
        </div>
    );
};

export default RedisStream;

