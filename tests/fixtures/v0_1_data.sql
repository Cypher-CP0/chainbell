INSERT INTO meta VALUES ('api_key', 'legacy-api-key');
INSERT INTO chains(chain,cursor,head,final_height,updated_at) VALUES ('c','{"next":11}',10,5,1700000000);
INSERT INTO subscriptions(id,chain,kind,filter,webhook_url,secret,deliver_on,status,created_at)
VALUES ('legacy','c','token_transfer','{}','http://Example.com/hook','legacy-webhook-secret-to-remove-everywhere','["included"]','active',1700000000);
INSERT INTO events(id,chain,family,kind,block_number,block_hash,tx_hash,data,status,created_at)
VALUES ('evt','c','evm','token_transfer',10,'0xabc','0xdef','{}','included',1700000000);
INSERT INTO event_subs VALUES ('evt','legacy');
INSERT INTO deliveries(id,subscription_id,event_id,stage,next_attempt_at,created_at)
VALUES ('dlv','legacy','evt','included',1700000000,1700000000);
