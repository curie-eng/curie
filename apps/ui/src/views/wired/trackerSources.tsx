// The sources a team routes work from: code hosts and trackers. The API states the
// same set as TRIGGER_LABEL_KINDS. Any other surface kind is a communication channel.
const TRACKER_SOURCES = [
  { kind: "github", name: "GitHub" },
  { kind: "gitlab", name: "GitLab" },
  { kind: "jira", name: "Jira" },
  { kind: "linear", name: "Linear" },
];

export function isTrackerSource(kind: string): boolean {
  return TRACKER_SOURCES.some((source) => source.kind === kind);
}

export function trackerSourceName(kind: string): string {
  return TRACKER_SOURCES.find((source) => source.kind === kind)?.name ?? kind;
}

export function TrackerSourceOptions() {
  return TRACKER_SOURCES.map((source) => (
    <option key={source.kind} value={source.kind}>
      {source.name}
    </option>
  ));
}
