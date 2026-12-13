import type { CoworkerTeam, CoworkerTeamConflictError } from "../../api/client";
import { ComingSoon } from "./WiredStubs";

export interface WiredTeamWorkSetupProps {
  team: CoworkerTeam;
  /** A successful write's readback. */
  onSaved: (team: CoworkerTeam) => void;
  /** A stale write; the caller shows the banner and swaps in `error.current`. */
  onConflict: (error: CoworkerTeamConflictError) => void;
}

// Placeholder body: the Work setup editor replaces it. The export and props are final.
export function WiredTeamWorkSetup(_props: WiredTeamWorkSetupProps) {
  return (
    <ComingSoon
      title="Work setup is coming"
      body="Work setup will let you define what kinds of work this team takes on and how much each may do on its own. Nothing is configurable here yet."
    />
  );
}
