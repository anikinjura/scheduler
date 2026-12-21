"""Installation identity is local; receiver grants are provisioned, never on wire."""
from dataclasses import dataclass
import re

CODE = re.compile(r"[^\W_][\w.-]{0,127}")


@dataclass(frozen=True)
class Installation:
    mode: str
    agent_code: str
    home_point: str

    def __post_init__(self):
        if self.mode not in ("test","production") or not all(
                type(x) is str and CODE.fullmatch(x) and x.upper()!="UNKNOWN"
                for x in (self.agent_code,self.home_point)):
            raise ValueError("invalid_installation")


def site_allowed(agent_code, home_point, subject_point, grants=()):
    if not all(type(x) is str and CODE.fullmatch(x) and x.upper()!="UNKNOWN"
               for x in (agent_code,home_point,subject_point)):
        return False
    return subject_point == home_point or (agent_code,subject_point) in grants
