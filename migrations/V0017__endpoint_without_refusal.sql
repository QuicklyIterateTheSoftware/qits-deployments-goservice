-- qits-5278: a person no longer refuses an endpoint. Nothing reads pd_endpoint_decision any more. It
-- stays, with its approvals: the deployer before this one needs it when it is put back.

-- What a person had refused goes, with every row of its path or port and its refusal: no release might
-- declare it, and the row would never leave the list. What a deployed release declares is declared
-- again by the next reconciliation. There was none in production on 2026-12-25.
DELETE FROM pd_endpoint p
USING pd_endpoint o
JOIN pd_endpoint_decision d ON d.endpoint_id = o.id AND NOT d.approved
WHERE (o.environment_id, o.project_slug, o.application_name, o.kind, o.target)
    = (p.environment_id, p.project_slug, p.application_name, p.kind, p.target);
