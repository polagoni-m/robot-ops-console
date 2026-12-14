import { useEffect, useRef } from "react";
import uPlot from "uplot";

/** Thin uPlot wrapper: re-uses one chart instance and only calls setData on updates. */
export default function LivePlot({ title, t, y, unit, color }: { title: string; t: number[]; y: number[]; unit: string; color: string }) {
  const el = useRef<HTMLDivElement>(null);
  const plot = useRef<uPlot | null>(null);

  useEffect(() => {
    if (!el.current) return;
    plot.current = new uPlot(
      {
        title,
        width: el.current.clientWidth || 600,
        height: 160,
        scales: { x: { time: true } },
        axes: [{ stroke: "#8a94a8" }, { stroke: "#8a94a8", label: unit }],
        series: [{}, { label: title, stroke: color, width: 2 }],
        legend: { show: false },
      },
      [[], []],
      el.current,
    );
    return () => plot.current?.destroy();
  }, [title, unit, color]);

  useEffect(() => {
    plot.current?.setData([t, y]);
  }, [t, y]);

  return <div ref={el} data-testid={`plot-${title}`} data-points={t.length} />;
}
