"""Run with PG* targeting a local test DB. Temporary tables only."""
import subprocess
from pathlib import Path

src = (Path(__file__).resolve().parents[1]/'src/state_export/exporter.rs').read_text()
q = src.split('async fn export_production_monthly(',1)[1].split('r#"',1)[1].split('"#',1)[0]
# KGS identifiers from the 22 Dec Kansas delivery, matched on 25 Dec.
fixture = """
BEGIN;
CREATE TEMP TABLE ks_well(internal_well_id text,is_tombstoned boolean);
INSERT INTO ks_well VALUES ('15001000030001',false),('15001010000000',false),('15001010000001',false);
CREATE TEMP TABLE ks_lease(id int,lease_kid text,product text);
INSERT INTO ks_lease VALUES (1,'1001129471','oil'),(2,'1001106203','oil');
CREATE TEMP TABLE ks_well_lease_link(well_id text,lease_id int,product text,link_method text,confidence numeric);
INSERT INTO ks_well_lease_link VALUES ('15001000030001',1,'oil','exact_identifier',1),
 ('15001010000000',2,'oil','exact_identifier',1),('15001010000001',2,'oil','exact_identifier',1);
-- Adversarial duplicate evidence must not increase the count.
INSERT INTO ks_well_lease_link VALUES ('15001010000000',2,'oil','exact_api_number',1);
CREATE TEMP TABLE ks_lease_production_month(id int,lease_kid text,product text,year int,month int,
 production_volume numeric,reported_lease_name text,dor_code text,api_number_raw text,field_name text,
 producing_zone text,operator text,county text,township text,township_direction text,range text,
 range_direction text,section text,spot text,source_latitude numeric,source_longitude numeric,
 source_crs text,reported_contributing_wells int,source_url text,record_kind text DEFAULT 'monthly');
INSERT INTO ks_lease_production_month(id,lease_kid,product,year,month)
 VALUES (1,'1001129471','oil',2026,7),(2,'1001106203','oil',2026,7),(3,'1001106203','gas',2026,7);
"""
for _ in range(2):
    sql=fixture+'SELECT id,verified_member_count FROM ('+q.replace('$1','NULL').replace('$2','NULL')+') x ORDER BY id; ROLLBACK;'
    out=subprocess.check_output(['psql','-XAtq','-v','ON_ERROR_STOP=1'],input=sql,text=True)
    assert out.splitlines()==['1|1','2|2','3|0'], out
assert 'well_source_key: None' in src.split('async fn export_production_monthly(',1)[1]
