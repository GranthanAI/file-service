import posixpath

from app.core.config import settings
from app.core.exceptions import InvalidContentTypeError

# Browsers report an empty or generic type for many files (.md, .csv, source code, .zip on some systems); the extension decides
# what the file is, and a generic type is accepted only together with an allowed extension.
GENERIC_MIME_TYPES = {"application/octet-stream", "binary/octet-stream"}


def _normalize(content_type: str) -> str:
    return content_type.split(";")[0].strip().lower()


def _extension(filename: str) -> str:
    base = posixpath.basename(filename.replace("\\", "/")).lower()
    return base.rsplit(".", 1)[1] if "." in base.strip(".") else ""


def _mime_allowed(ct: str) -> bool:
    return ct in {m.lower() for m in settings.allowed_mime_types} or ct.startswith("text/")


def extension_allowed(filename: str) -> bool:
    """Allowed by extension ("report.PDF", "main.py") or, for extensionless files, by well-known name ("Dockerfile")."""
    ext = _extension(filename)
    if ext:
        return ext in settings.allowed_extensions
    return posixpath.basename(filename.replace("\\", "/")).lower() in settings.allowed_filenames


def assert_allowed(content_type: str, filename: str | None = None) -> None:
    """Upload policy (docs/LLD.md §1, §5.1) — called from upload_service.initiate_upload() before anything is written to
    PostgreSQL or MinIO. Step 1 of the trust chain (declared type only); see storage/object_verifier.py for the rest.

    With a filename (the normal case) the file must have an allowed EXTENSION, and its declared type must be an allowed type,
    any text/* type, or a generic type (application/octet-stream). Without a filename only the declared type is checked.
    The type match is exact: "application/pdf-malicious" is not "application/pdf"."""
    ct = _normalize(content_type)
    if filename is None:
        if not _mime_allowed(ct):
            raise InvalidContentTypeError(content_type)
        return
    if not extension_allowed(filename):
        ext = _extension(filename)
        what = f"'.{ext}' files" if ext else f"'{filename}'"
        raise InvalidContentTypeError(content_type, detail=f"{what} aren't supported yet. You can add documents (PDF, Word, PowerPoint, "
                                      "Excel, HTML), text, Markdown, CSV, source code and .zip archives.")
    if not (_mime_allowed(ct) or ct in GENERIC_MIME_TYPES):
        raise InvalidContentTypeError(content_type)
