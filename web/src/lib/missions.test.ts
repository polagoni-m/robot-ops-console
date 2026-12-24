import { afterEach, describe, expect, it, vi } from "vitest";
import { cancelMission, createAndAssign, sortMissions, type Mission } from "./missions";

const m = (id: string, state: Mission["state"], updated_at: number, version = 1): Mission => ({
  mission_id: id, state, version, robot_id: null, pickup: "a", dropoff: "b", priority: 5, reason: null, updated_at,
});
const reply = (status: number, body: unknown) => new Response(JSON.stringify(body), { status });

afterEach(() => vi.unstubAllGlobals());

describe("sortMissions", () => {
  it("puts active missions first, then newest", () => {
    const got = sortMissions([m("done", "COMPLETED", 9), m("old", "ASSIGNED", 1), m("new", "LOADED", 5)]);
    expect(got.map((x) => x.mission_id)).toEqual(["new", "old", "done"]);
  });
});

describe("mission commands", () => {
  it("assigns with the version the create returned and sends the idempotency key", async () => {
    const f = vi.fn().mockResolvedValueOnce(reply(201, m("m1", "CREATED", 1, 1))).mockResolvedValueOnce(reply(200, m("m1", "ASSIGNED", 2, 2)));
    vi.stubGlobal("fetch", f);
    const got = await createAndAssign({ pickup: "a", dropoff: "b", robot_id: "r1" }, "tok", "key-12345");
    expect(got.version).toBe(2);
    expect(f.mock.calls[0][1].headers.get("Idempotency-Key")).toBe("key-12345");
    expect(f.mock.calls[1][0]).toBe("/dispatch/v1/missions/m1/assign");
    expect(f.mock.calls[1][1].headers.get("If-Match")).toBe('"1"');
  });
  it("explains a version conflict", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(reply(412, { detail: "mission has changed" })));
    await expect(cancelMission(m("m1", "ASSIGNED", 1, 2), "tok")).rejects.toThrow(/changed before the cancel/);
  });
});
