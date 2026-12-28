# claw3d-patches

Claw3D-side client files moved here from [RemyLoveLogicAI/claw3d-qoderwake-integration](https://github.com/RemyLoveLogicAI/claw3d-qoderwake-integration) at commit `c872e2fc2e03526be1b269b6c753f021bc01ac65` (repo-consolidation batch #5, B5-9).

These are **patch sources for a Claw3D checkout, not part of this adapter's runtime**. They keep their original paths under `src/` so they can be dropped into a Claw3D tree:

| File | Role |
|---|---|
| `src/lib/gateway/GatewayClient.ts` | Claw3D gateway client hook |
| `src/lib/runtime/createRuntimeProvider.ts` | Runtime provider factory, including the Qoderwake adapter type |
| `src/lib/office/floors.ts` | Office floor definitions, including the `qoderwake` floor provider |
| `src/features/office/components/OfficeFloorNav.tsx` | Office floor navigation UI |
| `src/lib/studio/settings.ts` | Studio settings types and normalization |
| `src/lib/studio/settings-store.ts` | Server-side studio settings persistence |

They import other Claw3D modules (`@/...`) that are not in this repo, so they do not build on their own. This repo's adapter, `qoderwake-claw3d-adapter.js`, remains the canonical Claw3D <-> Qoderwake bridge and is what `npm test` covers. These files are not imported by it.
