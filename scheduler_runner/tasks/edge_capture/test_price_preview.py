from contextlib import redirect_stdout
import io
import json
import subprocess
import sys
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from .price_preview import allow_maps, load_map, render, main, Rejected
from .price_model import observe
from .test_price_model import FIX,SCOPE,fixture

MID="00000000-0000-4000-8000-000000000044"
ENTITY="00000000-0000-4000-8000-000000000033"
MAPS=[FIX/"preview-map-v1.json",FIX/"preview-map-v17.json"]


def arguments(index=1):
    return ["--synthetic","--agent","lab","--point","pvz","--profile","test",
            "--component",str(index),"--map",str(MAPS[0]),"--allowed-map",str(MAPS[0]),"--allowed-map",str(MAPS[1]),
            "--observation",str(FIX/"orders.json"),"--message-id",MID,"--entity-id",ENTITY]


class PreviewTests(unittest.TestCase):
    def test_external_forms_literal_golden_and_no_local_ids(self):
        for i,v in enumerate((1,17)):
            args=arguments()
            args[args.index("--map")+1]=str(MAPS[i])
            cmd=[sys.executable,"-m","scheduler_runner.tasks.edge_capture.price_preview",*args]
            result=subprocess.run(cmd,capture_output=True,check=True)
            self.assertEqual(result.stdout,(FIX/f"preview-expected-v{v}.json").read_bytes())
            text=result.stdout.decode()
            self.assertFalse(any(value in text for value in ("10001","10002","10003","a"*64,"postingId","itemId")))
        one,two=[json.loads((FIX/f"preview-expected-v{v}.json").read_bytes())["message"] for v in (1,17)]
        self.assertEqual(one["messageId"],two["messageId"])
        self.assertEqual(one["entityKey"],two["entityKey"])
        self.assertEqual(one["payload"]["amountMinor"],two["payload"]["money"]["minor"])

    def test_no_database_no_network_and_unknown_distinct_from_zero(self):
        with patch("sys.argv",["preview",*arguments(0)]), patch("sqlite3.connect",side_effect=AssertionError), \
                patch("socket.socket",side_effect=AssertionError), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(),0)
        self.assertEqual(json.loads(out.getvalue())["message"]["payload"]["amountMinor"],0)
        observation=observe(fixture(),SCOPE)
        allowed=allow_maps(MAPS)
        draft=render(observation,3,MID,ENTITY,1,allowed[17],allowed)
        self.assertIsNone(draft["payload"]["money"]["minor"])
        self.assertEqual(draft["payload"]["quality"]["money"],"unknown")

    def test_invalid_profiles_duplicates_and_hidden_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            wrong=Path(directory)/"wrong.json"
            base=json.loads(MAPS[0].read_bytes())
            for key,token in (("price","bad"),("level","source"),("source","payload.hidden"),
                              ("level","bad.position.third"),("amountMinor","internal.postingId")):
                obj=json.loads(json.dumps(base))
                obj["fields"][key]=token
                wrong.write_text(json.dumps(obj))
                with self.assertRaises(Rejected):
                    load_map(wrong)
            wrong.write_text('{"schemaVersion":1,"schemaVersion":1,"fields":{}}')
            with self.assertRaisesRegex(Rejected,"duplicate_json_key"):
                load_map(wrong)
            obj=json.loads(json.dumps(base))
            obj["fields"]["level"]="position"
            wrong.write_text(json.dumps(obj))
            with self.assertRaisesRegex(Rejected,"preview_version_conflict"):
                allow_maps([MAPS[0],wrong])
            obj["schemaVersion"]=99
            wrong.write_text(json.dumps(obj))
            with self.assertRaisesRegex(Rejected,"preview_profile_not_allowed"):
                render(observe(fixture(),SCOPE),0,MID,ENTITY,1,load_map(wrong),allow_maps(MAPS))


if __name__=="__main__":
    unittest.main()
