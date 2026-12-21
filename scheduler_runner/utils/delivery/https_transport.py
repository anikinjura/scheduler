"""Loopback-only HTTPS transport adapter for TZ04 Sender."""
import ssl
import urllib.error
import urllib.parse
import urllib.request
from .sender import Response


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def validate_url(url, *, route="/ingest"):
    if type(url) is not str:
        raise ValueError("use exact loopback lab HTTPS endpoint")
    if route not in ("/ingest", "/camera/ingest", "/edge/ingest", "/operations/cloud/ingest", "/operations/opening/ingest", "/operations/copy/ingest", "/operations/cleanup/ingest", "/operations/update/ingest"):
        raise ValueError("unsupported lab route")
    uri = urllib.parse.urlsplit(url)
    if (uri.scheme != "https" or uri.hostname != "127.0.0.1" or not uri.port
            or uri.netloc != f"127.0.0.1:{uri.port}" or uri.path != route
            or uri.query or uri.fragment):
        raise ValueError("use exact loopback lab HTTPS endpoint")


class LoopbackTransport:
    def __init__(self,url,token,trust_file, *, route="/ingest"):
        validate_url(url, route=route)
        if not isinstance(token,str) or not token or any(x.isspace() for x in token):
            raise ValueError("separate lab token required")
        self.url,self.token=url,token
        ctx=ssl.create_default_context(cafile=trust_file)
        self.opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect(),
                                                urllib.request.HTTPSHandler(context=ctx))

    def __call__(self,body,*,timeout_ms):
        req=urllib.request.Request(self.url,data=body,headers={"Authorization":"Bearer "+self.token,
              "Content-Type":"application/json","Accept":"application/json"},method="POST")
        try:
            res=self.opener.open(req,timeout=timeout_ms/1000)
        except urllib.error.HTTPError as ex:
            res=ex
        with res:
            return Response(res.status,res.read(32769),res.headers.get("Retry-After"))
