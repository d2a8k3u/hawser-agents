import { StartError } from "./errors.ts";
import type { JsonObject } from "./core.ts";

export type TreeAgent<T> = {
  readonly name: string;
  readonly agent: JsonObject;
  readonly edges: readonly T[];
  readonly targets: readonly string[];
};

export type Tree<T, R = T> = {
  readonly root: R;
  readonly members: ReadonlyMap<string, T>;
  readonly reachable: readonly string[];
};

export type SecretGroups = {
  readonly user: Readonly<Record<string, string>>;
  readonly providers: Readonly<Record<string, string>>;
  readonly mcp: Readonly<Record<string, string>>;
};

const SECRET_GROUPS = ["user", "providers", "mcp"] as const;
const SECRET_CONFLICT = "secret_conflict";

export function reached<T extends TreeAgent<T>>(roots: readonly T[]): readonly T[] {
  const walked = new Set<T>(roots);
  for (const agent of walked) {
    for (const target of agent.edges) {
      walked.add(target);
    }
  }
  return [...walked];
}

function membersByName<T extends TreeAgent<T>>(agents: readonly T[]): Map<string, T> {
  const members = new Map<string, T>();
  for (const agent of agents) {
    const known = members.get(agent.name);
    if (known === undefined) {
      members.set(agent.name, agent);
    } else if (known !== agent) {
      throw new StartError(`agent name '${agent.name}' names two different agents`);
    }
  }
  return members;
}

export function agentTree<T extends TreeAgent<T>>(root: T): Tree<T> {
  const agents = reached([root]);
  const members = membersByName(agents);
  const targets = new Set(agents.flatMap((agent) => agent.targets));
  return { root, members, reachable: [...members.keys()].filter((name) => targets.has(name)) };
}

export function stepTree<T extends TreeAgent<T>, R>(root: R, steps: readonly T[]): Tree<T, R> {
  const members = membersByName(reached(steps));
  return { root, members, reachable: [...members.keys()] };
}

export function unionSecrets(members: readonly SecretGroups[]): SecretGroups {
  const [user, providers, mcp] = SECRET_GROUPS.map((group) => {
    const bound = new Map<string, string>();
    for (const member of members) {
      for (const [name, value] of Object.entries(member[group])) {
        const held = bound.get(name);
        if (held !== undefined && held !== value) {
          throw new StartError(`${SECRET_CONFLICT}: ${group}.${name}`);
        }
        bound.set(name, value);
      }
    }
    return Object.fromEntries(bound);
  });
  return { user, providers, mcp };
}
