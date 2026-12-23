import importlib.util
from datetime import datetime, timezone, timedelta
from pathlib import Path
import json
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[1]))
spec=importlib.util.spec_from_file_location('pilot',HERE/'pilot.py');pilot=importlib.util.module_from_spec(spec);spec.loader.exec_module(pilot)


class PilotTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()/'state'
        self.now=datetime(2026,12,23,tzinfo=timezone.utc)
        self.settings=pilot.make_config(self.root,'ЧЕБОКСАРЫ_115','HOST115','pvz115-pilot',commit='a'*40,now=self.now)

    def test_identity_deadline_stop(self):
        self.assertEqual(pilot.load_settings(self.root,'ЧЕБОКСАРЫ_115','host115',now=self.now,run=True),self.settings)
        for pvz,host,now in [('ЧЕБОКСАРЫ_143','HOST115',self.now),('ЧЕБОКСАРЫ_115','OTHER',self.now),('ЧЕБОКСАРЫ_115','HOST115',self.now+timedelta(days=3))]:
            with self.assertRaises(ValueError): pilot.load_settings(self.root,pvz,host,now=now,run=True)
        (self.root/'STOP').touch()
        with self.assertRaises(ValueError): pilot.load_settings(self.root,'ЧЕБОКСАРЫ_115','host115',now=self.now,run=True)
        with self.assertRaises(FileExistsError): pilot.make_config(self.root,'ЧЕБОКСАРЫ_115','HOST115','pvz115-pilot',commit='a'*40,now=self.now)

    def test_wrong_pvz_and_ini(self):
        for wrong in ('143','1115','115-other','another_1150'):
            with self.assertRaises(ValueError): pilot.validate_pvz(wrong)
        ini=self.root/'pilot.ini';ini.write_text(ini.read_text().replace('pvz115-pilot','foreign'))
        with self.assertRaises(ValueError): pilot.load_settings(self.root,'ЧЕБОКСАРЫ_115','host115',now=self.now,run=True)

    def test_camera_new_database_and_idempotence(self):
        pilot.init_camera(self.root,self.settings)
        self.assertEqual(pilot.db_status(self.root,'camera.sqlite')['schema'],2)
        backup=self.root/'camera-v1-backup.sqlite';self.assertTrue(backup.is_file())
        before=backup.read_bytes();pilot.init_camera(self.root,self.settings);self.assertEqual(backup.read_bytes(),before)
        with sqlite3.connect(self.root/'camera.sqlite') as db:
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone()[0],'ok')
            self.assertEqual(db.execute('SELECT point FROM installation_home').fetchone()[0],self.settings['pvz'])
        with self.assertRaises(ValueError): pilot.init_camera(self.root,{**self.settings,'agent':'foreign'})

    def test_no_migration_existing_v1(self):
        from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore
        from scheduler_runner.tasks.reports.kpi_contract import load_profile
        KPIStore(self.root/'camera.sqlite',state_root=self.root,mode='production',agent_code=self.settings['agent'],home_point=self.settings['pvz'],profile=load_profile(pilot.REPO/'docs/kpi-agent/contracts/profile-v1.json'))
        with self.assertRaises(ValueError): pilot.init_camera(self.root,self.settings)
        self.assertEqual(pilot.db_status(self.root,'camera.sqlite')['schema'],1)
        self.assertFalse((self.root/'camera-v1-backup.sqlite').exists())

    def test_published_commit_pin(self):
        from types import SimpleNamespace
        expected='a'*40
        paths='tools/pvz115-pilot/pilot.py\ntools/pvz115-pilot/DEPLOY-115.md'
        with patch.object(pilot,'git_output',side_effect=[expected,pilot.BASE,paths]),patch.object(pilot.subprocess,'run',return_value=SimpleNamespace(returncode=0)):
            pilot.check_repo(expected)
        for responses in ([pilot.BASE],[expected,'f'*40],[expected,pilot.BASE,'scheduler_runner/runner.py']):
            with patch.object(pilot,'git_output',side_effect=responses):
                with self.assertRaises(ValueError): pilot.check_repo(expected)
        with patch.object(pilot,'git_output',side_effect=[expected,pilot.BASE,paths]),patch.object(pilot.subprocess,'run',return_value=SimpleNamespace(returncode=1)):
            with self.assertRaises(ValueError): pilot.check_repo(expected)
        with self.assertRaises(ValueError): pilot.check_repo('main')

    def test_capacity_send_and_stop(self):
        pilot.init_camera(self.root,self.settings)
        with patch.object(pilot,'MIN_FREE',10**30):
            with self.assertRaises(ValueError): pilot.enforce_capacity(self.root,'camera.sqlite')
        with patch.object(pilot,'db_status',return_value={'bytes':1,'attempts':1,'queue':{'pending':1}}):
            with self.assertRaises(ValueError): pilot.enforce_capacity(self.root,'camera.sqlite')
        with patch.object(pilot,'db_status',return_value={'bytes':1,'attempts':0,'queue':{'pending':2000}}):
            with self.assertRaises(ValueError): pilot.enforce_capacity(self.root,'camera.sqlite')
        with patch.object(pilot,'db_status',return_value={'bytes':1,'attempts':0,'queue':{'acked':1}}):
            with self.assertRaises(ValueError): pilot.enforce_capacity(self.root,'camera.sqlite')

    def test_commands_collect_only(self):
        for domain in ('health','cloud','camera'):
            with patch.object(pilot,'cloud_ini',return_value=self.root/'cloud.ini'),patch.object(pilot,'check_camera_manifest'),patch.object(pilot,'init_camera'):
                args,_=pilot.command(self.root,domain,self.settings)
                self.assertIn('collect',args);self.assertNotIn('send',args);self.assertNotIn('--fixture',args)
                self.assertNotIn('--url',args);self.assertNotIn('--token-file',args)
                self.assertIn('-I',args)

    def test_cloud_config_new_and_changes_blocked(self):
        (self.root/'cloud.json').write_text(json.dumps({'archive':str(self.root.parent/'archive')}))
        path=pilot.cloud_ini(self.root,self.settings)
        self.assertEqual(pilot.cloud_ini(self.root,self.settings),path)
        (self.root/'cloud.json').write_text(json.dumps({'archive':str(self.root.parent/'other')}))
        with self.assertRaises(ValueError): pilot.cloud_ini(self.root,self.settings)

    def test_real_collectors_in_isolated_fixture(self):
        from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder
        import os
        archive=self.root.parent/'archive';archive.mkdir()
        now=datetime.now(timezone.utc)
        slot=unv_path_builder(archive,'fixture',now.astimezone(timezone(timedelta(hours=3))))
        slot.mkdir(parents=True); f=slot/'file';f.touch();os.utime(f,(now.timestamp()-60,now.timestamp()-60))
        (self.root/'camera.json').write_text(json.dumps({
            'mode':'production','localPvz':self.settings['pvz'],'pickupPointCode':pilot.POINT,
            'agentCode':self.settings['agent'],'timezone':'+03:00','roots':{'local':str(archive)},
            'cameras':[{'cameraId':'unv_fixture','uid':'fixture','rootKey':'local','deviceCode':'fixture-camera'}],
            'profileVersion':1,'minFiles':1,'validityMs':7200000,'refreshMs':3600000
        }))
        self.assertEqual(pilot.run(self.root,'camera',self.settings),0)
        self.assertEqual(pilot.db_status(self.root,'camera.sqlite')['queue'],{'pending':1})
        (self.root/'cloud.json').write_text(json.dumps({'archive':str(archive)}))
        self.assertEqual(pilot.run(self.root,'cloud',self.settings),0)
        self.assertEqual(pilot.db_status(self.root,'operations.sqlite')['queue'],{'pending':1})
        self.assertEqual(pilot.db_status(self.root,'operations.sqlite')['attempts'],0)

if __name__=='__main__': unittest.main()
