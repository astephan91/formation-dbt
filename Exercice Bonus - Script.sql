-- =====================================================================
--  Seed data for source('hubspot', 'owners')  -- FAKE DATA for teaching
--  Target: PostgreSQL (teams is stored as JSONB)
-- =====================================================================

create schema if not exists hubspot;

drop table if exists hubspot.owners;

create table hubspot.owners (
    "id"          varchar(32) primary key,   -- HubSpot owner id (string)
    "email"       varchar(255),
    "teams"       jsonb,                     -- JSON array of {id, name, primary}
    "user_id"     bigint,
    "archived"    boolean not null default false,
    "last_name"   varchar(100),
    "created_at"  timestamptz,
    "first_name"  varchar(100),
    "updated_at"  timestamptz
);

-- Teams used below:
--   101 Sales France | 102 Sales DACH | 103 Sales Benelux
--   201 Customer Success | 301 Marketing | 401 Partnerships | 501 Support

insert into hubspot.owners
    ("id", "email", "teams", "user_id", "archived", "last_name", "created_at", "first_name", "updated_at")
values
-- ---------- single team (the normal case) ----------
('81000001', 'camille.martin@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true}]', 5001, false, 'Martin', '2023-01-09 09:12:00+01', 'Camille', '2025-11-02 14:20:00+01'),
('81000002', 'lucas.bernard@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true}]', 5002, false, 'Bernard', '2023-01-16 10:05:00+01', 'Lucas', '2025-10-18 08:45:00+02'),
('81000003', 'lea.dubois@acme-demo.com',
 '[{"id":"102","name":"Sales DACH","primary":true}]', 5003, false, 'Dubois', '2023-02-01 11:30:00+01', 'Léa', '2025-09-30 16:10:00+02'),
('81000005', 'chloe.robert@acme-demo.com',
 '[{"id":"201","name":"Customer Success","primary":true}]', 5005, false, 'Robert', '2023-03-06 09:00:00+01', 'Chloé', '2025-12-01 10:00:00+01'),
('81000006', 'louis.richard@acme-demo.com',
 '[{"id":"201","name":"Customer Success","primary":true}]', 5006, false, 'Richard', '2023-03-20 13:45:00+01', 'Louis', '2025-06-14 09:30:00+02'),
('81000007', 'emma.petit@acme-demo.com',
 '[{"id":"301","name":"Marketing","primary":true}]', 5007, false, 'Petit', '2023-04-03 08:50:00+02', 'Emma', '2025-11-21 17:05:00+01'),
('81000009', 'manon.leroy@acme-demo.com',
 '[{"id":"501","name":"Support","primary":true}]', 5009, false, 'Leroy', '2023-05-15 09:20:00+02', 'Manon', '2025-08-08 11:11:00+02'),
('81000013', 'sarah.lefebvre@acme-demo.com',
 '[{"id":"401","name":"Partnerships","primary":true}]', 5013, false, 'Lefebvre', '2023-09-04 10:00:00+02', 'Sarah', '2025-10-03 15:40:00+02'),
('81000016', 'raphael.david@acme-demo.com',
 '[{"id":"103","name":"Sales Benelux","primary":true}]', 5016, false, 'David', '2024-01-08 09:15:00+01', 'Raphaël', '2025-12-10 09:00:00+01'),
('81000017', 'jade.bertrand@acme-demo.com',
 '[{"id":"103","name":"Sales Benelux","primary":true}]', 5017, false, 'Bertrand', '2024-01-22 14:00:00+01', 'Jade', '2025-07-19 12:25:00+02'),
('81000018', 'adam.roux@acme-demo.com',
 '[{"id":"201","name":"Customer Success","primary":true}]', 5018, false, 'Roux', '2024-02-12 10:30:00+01', 'Adam', '2025-11-28 16:00:00+01'),
('81000019', 'lina.vincent@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true}]', 5019, false, 'Vincent', '2024-03-04 09:45:00+01', 'Lina', '2025-12-15 10:30:00+01'),
('81000022', 'tom.girard@acme-demo.com',
 '[{"id":"102","name":"Sales DACH","primary":true}]', 5022, false, 'Girard', '2024-05-13 11:00:00+02', 'Tom', '2025-09-02 08:15:00+02'),
('81000024', 'noah.lefevre@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true}]', 5024, false, 'Lefèvre', '2024-07-01 09:00:00+02', 'Noah', '2025-12-12 13:50:00+01'),
('81000025', 'rose.mercier@acme-demo.com',
 '[{"id":"301","name":"Marketing","primary":true}]', 5025, false, 'Mercier', '2024-08-19 10:10:00+02', 'Rose', '2025-10-27 09:05:00+01'),
('81000028', 'victor.bonnet@acme-demo.com',
 '[{"id":"401","name":"Partnerships","primary":true}]', 5028, false, 'Bonnet', '2025-01-13 09:30:00+01', 'Victor', '2025-11-05 14:00:00+01'),
('81000029', 'anna.fontaine@acme-demo.com',
 '[{"id":"201","name":"Customer Success","primary":true}]', 5029, false, 'Fontaine', '2025-03-03 10:00:00+01', 'Anna', '2025-12-08 11:20:00+01'),

-- ---------- several teams (-> 'Multi' / 999 downstream) ----------
('81000004', 'hugo.thomas@acme-demo.com',
 '[{"id":"102","name":"Sales DACH","primary":true},{"id":"401","name":"Partnerships","primary":false}]',
 5004, false, 'Thomas', '2023-02-13 14:00:00+01', 'Hugo', '2025-11-12 10:40:00+01'),
('81000008', 'nathan.durand@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true},{"id":"102","name":"Sales DACH","primary":false},{"id":"401","name":"Partnerships","primary":false}]',
 5008, false, 'Durand', '2023-04-17 09:30:00+02', 'Nathan', '2025-12-16 18:00:00+01'),
('81000015', 'zoe.garcia@acme-demo.com',
 '[{"id":"301","name":"Marketing","primary":true},{"id":"201","name":"Customer Success","primary":false}]',
 5015, false, 'Garcia', '2023-11-06 10:20:00+01', 'Zoé', '2025-09-25 15:15:00+02'),
('81000021', 'alice.morel@acme-demo.com',
 '[{"id":"501","name":"Support","primary":true},{"id":"201","name":"Customer Success","primary":false}]',
 5021, false, 'Morel', '2024-04-22 09:00:00+02', 'Alice', '2025-10-10 10:10:00+02'),
('81000027', 'clara.lambert@acme-demo.com',
 '[{"id":"103","name":"Sales Benelux","primary":true},{"id":"101","name":"Sales France","primary":false}]',
 5027, false, 'Lambert', '2024-11-04 11:45:00+01', 'Clara', '2025-12-17 09:40:00+01'),

-- ---------- archived owners (left the company) ----------
('81000010', 'jules.moreau@acme-demo.com',
 '[{"id":"501","name":"Support","primary":true}]', 5010, true, 'Moreau', '2023-06-05 10:00:00+02', 'Jules', '2024-09-30 18:00:00+02'),
('81000014', 'arthur.michel@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true}]', 5014, true, 'Michel', '2023-10-02 09:00:00+02', 'Arthur', '2025-03-31 17:30:00+02'),
('81000020', 'paul.fournier@acme-demo.com',
 null, 5020, true, 'Fournier', '2024-04-08 09:30:00+02', 'Paul', '2025-01-15 12:00:00+01'),

-- ---------- edge cases worth discussing with students ----------
-- teams is NULL
('81000011', 'ines.simon@acme-demo.com',
 null, 5011, false, 'Simon', '2023-07-10 09:00:00+02', 'Inès', '2025-05-20 10:00:00+02'),
-- teams is an EMPTY array: jsonb_array_length = 0 -> falls into 'Multi' with the current CASE!
('81000012', 'gabriel.laurent@acme-demo.com',
 '[]', 5012, false, 'Laurent', '2023-08-21 14:30:00+02', 'Gabriel', '2025-04-11 09:45:00+02'),
('81000023', 'eva.andre@acme-demo.com',
 '[]', 5023, false, 'André', '2024-06-10 10:00:00+02', 'Eva', '2025-08-29 16:30:00+02'),
-- teams is a JSON OBJECT, not an array: removed by WHERE jsonb_typeof(...) = 'array'
('81000026', 'ethan.dupont@acme-demo.com',
 '{"id":"101","name":"Sales France","primary":true}', 5026, false, 'Dupont', '2024-09-09 09:00:00+02', 'Ethan', '2025-11-30 11:00:00+01'),
-- owner with no linked HubSpot user
('81000030', 'maxime.rousseau@acme-demo.com',
 '[{"id":"101","name":"Sales France","primary":true}]', null, false, 'Rousseau', '2025-06-02 09:00:00+02', 'Maxime', '2025-12-18 08:30:00+01');

-- Quick check
-- select "id", "first_name", "last_name", jsonb_typeof("teams") as teams_type,
--        case when jsonb_typeof("teams") = 'array' then jsonb_array_length("teams") end as nb_teams
-- from hubspot.owners order by "id";