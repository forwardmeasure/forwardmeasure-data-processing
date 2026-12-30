# Sample client locations

Representative examples of what a client deploys to its own named location (design 3.5 of
`forwardmeasure-platform/docs/fdp-declarative-ingestion-design-2026-12-29.md`): source layouts and
entity mappings for the client's own files. They hold no client's name and no client's values.
FDP's tests mount them as the location a pipeline names; a client's real documents live only on
that client's read-only volume.

- `customer-master/`: a customer master export (`layouts/customer-master-v2.yaml`) and its mapping
  to FollowTheMoney entities (`mappings/customer-master-ftm-v1.yaml`).
