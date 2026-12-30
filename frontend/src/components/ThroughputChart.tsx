/** Vertical bar chart of events per time bucket (plain SVG, no chart lib). */

import type { ThroughputBucket } from '../api'

const CHART_HEIGHT = 140
const BAR_GAP = 2

function formatBucketLabel(iso: string, bucketSeconds: number): string {
  const date = new Date(iso)
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
  // Hourly buckets get the date too, so a 24h window stays readable.
  return bucketSeconds >= 3600 ? `${date.toLocaleDateString([], { month: 'short', day: 'numeric' })} ${time}` : time
}

export default function ThroughputChart({
  buckets,
  bucketSeconds,
}: {
  buckets: ThroughputBucket[]
  bucketSeconds: number
}) {
  if (buckets.length === 0) {
    return <p className="muted">No buckets in this window.</p>
  }

  const max = Math.max(...buckets.map((b) => b.count), 1)
  const width = Math.max(buckets.length * 12, 200)
  const barWidth = (width - BAR_GAP * (buckets.length - 1)) / buckets.length
  const peak = Math.max(...buckets.map((b) => b.count))

  return (
    <div className="chart">
      <svg
        width="100%"
        height={CHART_HEIGHT + 28}
        viewBox={`0 0 ${width} ${CHART_HEIGHT + 28}`}
        preserveAspectRatio="none"
        role="img"
        aria-label={`Throughput chart, peak ${peak} events per bucket`}
      >
        {buckets.map((b, i) => {
          const height = (b.count / max) * CHART_HEIGHT
          return (
            <rect
              key={b.bucket_start}
              x={i * (barWidth + BAR_GAP)}
              y={CHART_HEIGHT - height}
              width={barWidth}
              height={height}
              fill="#2f6fb2"
            >
              <title>{`${formatBucketLabel(b.bucket_start, bucketSeconds)}: ${b.count} events`}</title>
            </rect>
          )
        })}
      </svg>
      <div className="chart-axis">
        <span>{formatBucketLabel(buckets[0].bucket_start, bucketSeconds)}</span>
        <span>{formatBucketLabel(buckets[buckets.length - 1].bucket_start, bucketSeconds)}</span>
      </div>
      <p className="muted">Peak: {peak} events in one bucket</p>
    </div>
  )
}
