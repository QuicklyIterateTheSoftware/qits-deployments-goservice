-- qits-5017: the node whose public name the public hosts point to, as its swarm hostname in lower
-- case. No row, as before: they point to node.<domain>.
CREATE TABLE pd_public_ingress_node (
    one  boolean PRIMARY KEY DEFAULT true CHECK (one),
    node text NOT NULL
);
