# FDP's own named location: `platform`

The documents here are deployed to the read-only volume FDP declares as the location `platform`
(design 3.5 of `forwardmeasure-platform/docs/fdp-declarative-ingestion-design-2026-12-29.md`).
Specifications reference them as `location://platform/<path>` with their SHA-256.

- `layouts/`: source and target layouts: World-Check Premium; OFAC's SDN list in its classic
  files (SDN, ADD, ALT, SDN_COMMENTS) and its XML file; the FollowTheMoney entity layout; the
  screening document (`screening-document-v2.json`), a JSON copy of Entity Intelligence's
  `screening-document-schema-v2.yaml` in forwardmeasure-platform-data-contracts, which
  fdp-transforms' `ScreeningDocumentLayoutTest` keeps equal to it.
- `mappings/`: entity mappings to FollowTheMoney entities (World-Check; OFAC classic and XML,
  which give the same entity ids).
- `indexes/`: OpenSearch index definitions the sinks create (FtM entities).
- `tables/`: tables that function packs use (none yet; the packs' own tables are in their jars,
  pinned by SHA-256).

Client-proprietary documents never go here; they go in the client's own location.
