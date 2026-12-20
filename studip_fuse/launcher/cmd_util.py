import argparse as argparse
import logging
import os

from more_itertools import flatten
from yarl import URL

from studip_fuse import __version__ as prog_version

log = logging.getLogger(__name__)


def parse_args(dirs, argv=None, prog=None):
    opts_parser = argparse.ArgumentParser(add_help=False, prog=prog)
    opts_parser.add_argument("-o", help="FUSE-like options", nargs="+", action=StoreNameValuePair(opts_parser))
    opts_parser.add_argument("-d", "--debug", help="turn on all debugging options", action="store_true")
    opts_parser.add_argument("-v", "--debug-logging", help="turn on debug logging", action="store_true")
    opts_parser.add_argument("--debug-aio", help="turn on asyncio debug logging", action="store_true")

    studip_opts = opts_parser.add_argument_group("Stud.IP Driver Options")
    studip_opts.add_argument("--format", help="format specifier for virtual paths",
                             default="{semester-lexical}/{course-class}/{course}/{course-type}/{short-path}/{file-name}")
    studip_opts.add_argument("--cache-dir", "--cache", help="path to cache directory",
                             default=dirs.user_cache_dir)
    studip_opts.add_argument("--studip-url", "--studip", help="Stud.IP API URL, either the legacy REST API "
                                                              "(.../api.php/) or the JSON:API (.../jsonapi.php/v1/)",
                             type=URL, default="https://studip.uni-passau.de/studip/api.php/")
    studip_opts.add_argument("--extras", help="comma-separated extras to generate in each course folder (JSON:API only): "
                                              "'announcements' and 'wiki' as Markdown files, 'links' as HTML shortcuts "
                                              "to the course's other tabs. Use a format with a subfolder after {course} "
                                              "for the files, e.g. {semester-lexical}/{course}/files/{short-path}/{file-name}",
                             type=lambda v: frozenset(x.strip() for x in v.split(",") if x.strip()), default=frozenset())
    studip_opts.add_argument("--unlock-locked-files", action="store_true",
                             help="download files that Stud.IP only locks in its web frontend (JSON:API only): copy "
                                  "each into a '.studip-fuse' folder in your personal files, download the copy, then "
                                  "delete it. This writes to your Stud.IP account, so it is off by default.")
    studip_opts.add_argument("--writable", action="store_true",
                             help="allow creating, modifying and deleting files and folders wherever Stud.IP grants "
                                  "you write access (JSON:API only). Writes go to your Stud.IP account, so this is off "
                                  "by default; read-only folders stay read-only.")
    studip_opts.add_argument("--api", help="Stud.IP API to use; 'auto' uses the JSON:API if the URL points to it "
                                           "or if the instance no longer provides the legacy REST API (Stud.IP 6+)",
                             choices=["auto", "legacy", "jsonapi"], default="auto")

    auth_opts = opts_parser.add_argument_group("Authentication Options")
    auth_opts.add_argument("--login-method", help="method for logging in to Stud.IP session",
                           choices=['shib', 'oauth', 'basic', 'token'], default="oauth")
    auth_opts.add_argument("--pwfile", help="path to password file or '-' to read from stdin (for 'basic' and 'shib' auth; "
                                            "for 'token' auth the personal access token created in your Stud.IP profile)",
                           default=os.path.join(dirs.user_config_dir, ".studip-pw"))
    auth_opts.add_argument("--pwcmd", help="command that prints the password (or token) instead of reading --pwfile, "
                                           "e.g. 'secret-tool lookup service studip-fuse user mueller123'")
    auth_opts.add_argument("--shib-url", "--sso", help="Stud.IP SSO URL", type=URL,
                           default="https://studip.uni-passau.de/studip/index.php?again=yes&sso=shib")
    oauth_client_key_default = "[internal key for given Stud.IP instance]"
    auth_opts.add_argument("--oauth-client-key", help="path to JSON file containing OAuth Client Key and Secret",
                           default=oauth_client_key_default)
    auth_opts.add_argument("--oauth-session-token", help="path to file where the session keys should be read from/stored to",
                           default=os.path.join(dirs.user_config_dir, ".studip-oauth-session"))
    auth_opts.add_argument("--oauth-no-login", help="disable interactive OAuth authentication when no valid session token is found",
                           action="store_true")
    auth_opts.add_argument("--oauth-no-browser", help="don't automatically open the browser during interactive OAuth authentication",
                           action="store_true")
    auth_opts.add_argument("--oauth-no-store", help="don't store the new session token obtained after logging in",
                           action="store_true")  # customize oauth timeout?, port, URLs...

    fuse_opts = opts_parser.add_argument_group("FUSE Options")
    fuse_opts.add_argument("-f", "--foreground", help="run in foreground", action="store_true")
    fuse_opts.add_argument("-s", "--nothreads", help="single threads for FUSE", action="store_true")
    fuse_opts.add_argument("--allow-other", help="allow access by all users", action="store_true")
    fuse_opts.add_argument("--allow-root", help="allow access by root", action="store_true")
    fuse_opts.add_argument("--nonempty", help="allow mounts over non-empty file/dir", action="store_true")
    fuse_opts.add_argument("--umask", help="set file permissions (octal)", action="store")
    fuse_opts.add_argument("--uid", help="set file owner", action="store")
    fuse_opts.add_argument("--gid", help="set file group", action="store")
    fuse_opts.add_argument("--default-permissions", help="enable permission checking by kernel", action="store_true")
    fuse_opts.add_argument("--debug-fuse", help="enable FUSE debug mode (includes --foreground)", action="store_true")

    parser = argparse.ArgumentParser(
        prog=prog,
        description="studip-fuse is a FUSE (file-system in user-space) driver that provides files from lectures in "
                    "the course management tool Stud.IP on your computer.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        parents=[opts_parser])
    parser.add_argument("user", help="Stud.IP username")
    parser.add_argument("mount", help="path to mount point", type=lambda x: os.path.normpath(os.path.expanduser(x)))
    parser.add_argument("-V", "--version", action="version", version="%(prog)s " + prog_version)

    args = parser.parse_args(argv)

    if args.debug:
        args.debug_logging = True
        args.debug_fuse = True
        args.debug_aio = True
    if args.oauth_client_key == oauth_client_key_default:
        args.oauth_client_key = None

    fuse_args = {a.dest: getattr(args, a.dest, None) for a in fuse_opts._group_actions
                 if getattr(args, a.dest, None) is not None}
    return args, fuse_args


def StoreNameValuePair(option_parser):
    class anonymous_class(argparse.Action):
        def __call__(self, parser, namespace, values, option_string=None):
            ignored_values = []
            values = flatten(v.split(',') for v in values)
            for value in values:
                if value in ["dev", "nodev", "exec", "noexec", "suid", "nosuid", "ro", "rw"]:
                    # -o arguments set automatically from fstab that should be ignored
                    # (read-only vs read-write is controlled by --writable, not the mount option)
                    ignored_values.append(value)
                else:
                    option_parser.parse_args(["--" + value], namespace)
            if ignored_values:
                log.debug("Ignoring arguments %s" % ", ".join(ignored_values))

    return anonymous_class


def get_version(details=True, path=False):
    import inspect

    version = prog_version
    try:
        from importlib.metadata import PackageNotFoundError, version as dist_version
        installed = dist_version("studip-fuse")
        if installed != prog_version:
            version = "{} (installed as {})".format(prog_version, installed)
    except PackageNotFoundError:
        pass

    if details and path:
        version += " (at location {})".format(os.path.dirname(inspect.getfile(inspect.currentframe())))
    return "Studip-Fuse {}".format(version)


def get_environment():
    import platform

    from refuse.high import get_fuse_libfile, get_fuse_version

    return "%s with FUSE %s (%s) running via %s %s on %s" \
           % (get_version(), get_fuse_version(), get_fuse_libfile(),
              platform.python_implementation(), platform.python_version(), platform.platform())
