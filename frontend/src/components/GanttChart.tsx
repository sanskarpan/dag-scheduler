import { useEffect, useRef, useState } from 'react';
import * as d3 from 'd3';
import type { TaskInstance } from '../api/types';
import { STATE_HEX } from '../lib/format';

interface Props {
  tasks: TaskInstance[];
  topoOrder: string[];
}

export function GanttChart({ tasks, topoOrder }: Props) {
  const svgRef = useRef<SVGSVGElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const [containerWidth, setContainerWidth] = useState(0);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const ro = new ResizeObserver((entries) => {
      setContainerWidth(entries[0]?.contentRect.width ?? 0);
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  useEffect(() => {
    if (!svgRef.current || !containerRef.current) return;
    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();

    const width = containerRef.current.clientWidth || 800;
    const rowH = 32;
    const marginLeft = 140;
    const marginRight = 20;
    const marginTop = 30;
    const marginBottom = 20;

    const visibleTasks = tasks.filter((t) => t.StartedAt || t.QueuedAt);
    if (visibleTasks.length === 0) {
      svg
        .attr('width', width)
        .attr('height', 80)
        .append('text')
        .attr('x', width / 2)
        .attr('y', 40)
        .attr('fill', '#475569')
        .attr('text-anchor', 'middle')
        .text('No timing data yet');
      return;
    }

    const allTimes = visibleTasks.flatMap((t) =>
      ([t.QueuedAt, t.StartedAt, t.EndedAt].filter(Boolean) as string[])
    );
    const extentResult = d3.extent(allTimes.map((s) => new Date(s)));
    const tMin = extentResult[0];
    const tMax = extentResult[1];
    if (!tMin || !tMax) return;

    const height = marginTop + topoOrder.length * rowH + marginBottom;
    svg.attr('width', width).attr('height', height);

    const x = d3
      .scaleTime()
      .domain([tMin, tMax])
      .range([marginLeft, width - marginRight]);

    // X axis
    svg
      .append('g')
      .attr('transform', `translate(0,${marginTop})`)
      .call(d3.axisTop(x).ticks(5))
      .call((g) => g.select('.domain').remove())
      .call((g) =>
        g.selectAll<SVGTextElement, unknown>('text').attr('fill', '#94a3b8').attr('font-size', 10)
      );

    // Grid lines
    svg
      .append('g')
      .attr('transform', `translate(0,${marginTop})`)
      .call(
        d3
          .axisTop(x)
          .ticks(5)
          .tickSize(-(height - marginTop - marginBottom))
          .tickFormat(() => '')
      )
      .call((g) => g.select('.domain').remove())
      .call((g) => g.selectAll<SVGLineElement, unknown>('line').attr('stroke', '#1e293b'));

    // Rows
    topoOrder.forEach((taskId, i) => {
      const y = marginTop + i * rowH + 4;
      const taskTIs = tasks.filter((t) => t.TaskID === taskId);

      // Task label
      svg
        .append('text')
        .attr('x', marginLeft - 6)
        .attr('y', y + rowH / 2 - 4)
        .attr('text-anchor', 'end')
        .attr('fill', '#94a3b8')
        .attr('font-size', 11)
        .attr('font-family', 'monospace')
        .text(taskId);

      taskTIs.forEach((ti) => {
        const color = STATE_HEX[ti.State] ?? '#475569';

        // Queue bar (light) — time spent waiting before start
        if (ti.QueuedAt && ti.StartedAt) {
          const x1 = x(new Date(ti.QueuedAt));
          const x2 = x(new Date(ti.StartedAt));
          if (x2 > x1) {
            svg
              .append('rect')
              .attr('x', x1)
              .attr('y', y + 4)
              .attr('width', x2 - x1)
              .attr('height', rowH - 8)
              .attr('fill', color)
              .attr('opacity', 0.3)
              .attr('rx', 2);
          }
        }

        // Run bar (solid) — time spent executing
        if (ti.StartedAt) {
          const x1 = x(new Date(ti.StartedAt));
          const x2 = ti.EndedAt ? x(new Date(ti.EndedAt)) : x(tMax);
          if (x2 > x1) {
            svg
              .append('rect')
              .attr('x', x1)
              .attr('y', y + 2)
              .attr('width', Math.max(4, x2 - x1))
              .attr('height', rowH - 4)
              .attr('fill', color)
              .attr('opacity', 0.85)
              .attr('rx', 2)
              .append('title')
              .text(`${taskId}: ${ti.State}`);
          }
        }
      });
    });
  }, [tasks, topoOrder, containerWidth]);

  return (
    <div ref={containerRef} className="w-full h-full overflow-auto bg-slate-950">
      <svg ref={svgRef} />
    </div>
  );
}
