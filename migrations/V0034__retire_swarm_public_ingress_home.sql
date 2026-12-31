-- qits-6061: public-ingress runs solely on standalone public-endpoint hosts, never as a Swarm service.
-- Remove any stale Swarm service home row left behind from before the cutover.
DELETE FROM pd_service_home
WHERE application = 'public-ingress'
   OR application LIKE '%:public-ingress'
   OR service = 'dev-public-ingress';
