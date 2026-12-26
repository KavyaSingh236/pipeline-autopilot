import { useEffect, useState } from "react";
import { getDatabaseSettings } from "./api";

export function useLiveStatus() {
  const [connected, setConnected] = useState(false);
  const [lastEvent, setLastEvent] = useState(null);
  useEffect(() => {
    let alive = true, timer;
    async function poll() {
      try {
        const data = await getDatabaseSettings();
        if (alive) {
          setConnected(!data.error);
          setLastEvent(data);
        }
      } catch {
        if (alive) setConnected(false);
      }
      if (alive) timer = setTimeout(poll, 15000);
    }
    poll();
    return () => { alive = false; clearTimeout(timer); };
  }, []);
  return {connected, lastEvent};
}
