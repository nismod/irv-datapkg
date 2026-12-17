# 0010 Private layers in published results runs

Status: proposed

## Context

ADR 0009 makes GADM, and every layer derived from it, private. open-gira's
published results (catalogue spec section 8) include GADM-derived admin
boundaries and HydroBASINS with GADM codes, and may include layers derived
from other private inputs (IRIS, CHAZ or Emanuel tracks, unreleased NbS
suitability). Section 8 only covered public runs.

## Decision

- A results layer is private if any catalogue dataset it derives from is
  private, or if the producer marks it so. Publishing it as public needs an
  explicit, recorded override.
- Private layers live under `{BASE}-private/results/{producer}/{run}/`, with
  the same layout as the public run root. A run may be public, mixed or
  private, and both parts share one run id.
- Both run roots list every layer and its access (`irv:layers`), so the public
  part shows that private layers exist without exposing them.
- The full config goes in the private part; the public copy may be redacted.
- Consumers that serve data publicly must not serve private layers unless the
  licence allows it.

Details: catalogue spec section 8, "Private layers (proposed)".

## Consequences

- The first real open-gira results run needs this implemented before it can
  include the admin and HydroBASINS layers.
- infra-risk-vis cannot serve GADM-derived boundaries as public map tiles
  without GADM's permission or a switch to geoBoundaries.
- Making a private layer public later means publishing a new run revision.
