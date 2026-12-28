#!/usr/bin/env bash
set -euo pipefail

# Each project has an independent lockfile. Check the settings pnpm actually
# resolves in both directories, including the 24-hour release quarantine.
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
projects=(web api/codegen)
policy=(engineStrict=true minimumReleaseAge=1440 strictPeerDependencies=true)

failed=0
for project in "${projects[@]}"; do
  builds='{}'
  if [[ "${project}" == web ]]; then
    builds='{"msw":false}'
  fi
  for setting in "${policy[@]}" "allowBuilds=${builds}"; do
    key="${setting%%=*}"
    expected="${setting#*=}"
    actual="$(pnpm --dir "${repo_root}/${project}" config get "${key}" --json | tr -d '[:space:]')"
    if [[ "${actual}" != "${expected}" ]]; then
      printf '%s: expected %s=%s in pnpm-workspace.yaml, got %s\n' \
        "${project}" "${key}" "${expected}" "${actual}" >&2
      failed=1
    fi
  done
done

if [[ "${failed}" -ne 0 ]]; then
  echo "npm supply-chain policy is not in effect for every pnpm project" >&2
  exit 1
fi

echo "npm supply-chain policy is in effect for: ${projects[*]}"
