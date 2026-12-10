import { useEffect, useState } from 'react';
import { getDatabaseSettings } from '@/lib/api';

// Tells pages whether the pipeline reads the Google Trends demo or the company database.
export default function useSource() {
  const [src, setSrc] = useState({ custom: false, table: null, schema: null });
  useEffect(() => {
    let alive = true;
    getDatabaseSettings()
      .then((d) => alive && setSrc({ custom: !!d.active, table: d.table, schema: d.schema }))
      .catch(() => {});
    return () => { alive = false; };
  }, []);
  return src;
}
