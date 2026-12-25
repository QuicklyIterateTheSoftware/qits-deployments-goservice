-- qits-5263: whether a path is refused only because another service of the project has one that
-- overlaps it. The service's credential states such a path all the same, and the public ingress decides
-- who holds it; one that is refused for another reason is not stated. Only a deployed path has it.
-- The deployer before this one writes rows without it, and the next reconciliation sets it again.
ALTER TABLE pd_endpoint ADD COLUMN contested boolean NOT NULL DEFAULT false;
