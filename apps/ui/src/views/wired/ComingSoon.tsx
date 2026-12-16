import { C } from "../../tokens";
import { Card } from "../../primitives";

export function ComingSoon({ title, body }: { title: string; body: string }) {
  return (
    <Card>
      <div
        style={{
          display: "flex",
          flexDirection: "column",
          alignItems: "center",
          justifyContent: "center",
          textAlign: "center",
          padding: "56px 20px",
          gap: 12,
        }}
      >
        <div
          style={{
            width: 44,
            height: 44,
            borderRadius: 10,
            border: "1px solid " + C.borderStrong,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            color: C.muted,
            fontSize: 20,
          }}
        >
          ○
        </div>
        <div style={{ fontSize: 15, color: C.text }}>{title}</div>
        <div style={{ fontSize: 13, color: C.muted, maxWidth: 420 }}>{body}</div>
      </div>
    </Card>
  );
}
