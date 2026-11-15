import pytest

from app.core.exceptions import InvalidContentTypeError, UploadSizeExceededError
from app.validation import content_type, size_limits


class TestContentTypeValidation:
    def test_allowed_content_type_passes(self) -> None:
        content_type.assert_allowed("application/pdf")  # should not raise

    def test_allowed_content_type_is_case_insensitive(self) -> None:
        content_type.assert_allowed("APPLICATION/PDF")  # should not raise

    def test_disallowed_content_type_raises(self) -> None:
        with pytest.raises(InvalidContentTypeError):
            content_type.assert_allowed("application/x-msdownload")

    def test_prefix_spoofed_content_type_is_rejected(self) -> None:
        """Same exact-match principle as object_verifier.py (docs/LLD.md §3.5)."""
        with pytest.raises(InvalidContentTypeError):
            content_type.assert_allowed("application/pdf-malicious")


class TestFileTypePolicy:
    """Which files may be uploaded: documents, text, Markdown, CSV, source code and .zip, decided by extension plus a sane type."""

    @pytest.mark.parametrize("filename,declared", [
        ("report.pdf", "application/pdf"),
        ("notes.txt", "text/plain"),
        ("README.md", "text/markdown"),
        ("README.md", ""),                                   # many browsers send nothing for .md
        ("data.csv", "text/csv"),
        ("data.csv", "application/vnd.ms-excel"),            # Windows reports Excel's type for .csv
        ("plan.docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
        ("old.doc", "application/msword"),
        ("deck.pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
        ("sheet.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        ("page.html", "text/html"),
        ("main.py", "text/x-python"),
        ("main.py", "application/octet-stream"),
        ("App.tsx", "application/octet-stream"),
        ("lib.rs", "text/plain"),
        ("Dockerfile", "application/octet-stream"),
        ("bundle.zip", "application/zip"),
        ("bundle.zip", "application/x-zip-compressed"),
        ("bundle.ZIP", "application/octet-stream"),
        ("REPORT.PDF", "application/pdf"),
    ])
    def test_supported_files_pass(self, filename: str, declared: str) -> None:
        if declared == "":
            declared = "application/octet-stream"
        content_type.assert_allowed(declared, filename)

    @pytest.mark.parametrize("filename,declared", [
        ("virus.exe", "application/x-msdownload"),
        ("virus.exe", "text/plain"),                         # a friendly type does not rescue a bad extension
        ("tool.dll", "application/octet-stream"),
        ("setup.msi", "application/octet-stream"),
        ("photo.png", "image/png"),
        ("movie.mp4", "video/mp4"),
        ("archive.tar.gz", "application/gzip"),
        ("archive.7z", "application/octet-stream"),
        ("report.pdf.exe", "application/pdf"),               # the LAST extension counts
        ("noextension", "application/octet-stream"),
        (".env", "text/plain"),                              # secrets file: never indexed
        ("script.pdf", "application/x-msdownload"),          # allowed extension, hostile declared type
        ("notes.txt", "application/pdf-malicious"),
    ])
    def test_everything_else_is_rejected(self, filename: str, declared: str) -> None:
        with pytest.raises(InvalidContentTypeError):
            content_type.assert_allowed(declared, filename)

    def test_the_error_says_what_is_supported(self) -> None:
        with pytest.raises(InvalidContentTypeError, match=r"'\.exe' files aren't supported yet.*\.zip"):
            content_type.assert_allowed("application/octet-stream", "virus.exe")

    def test_the_policy_is_configurable(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from app.core.config import settings

        monkeypatch.setattr(settings, "ALLOWED_EXTENSIONS", "pdf")
        with pytest.raises(InvalidContentTypeError):
            content_type.assert_allowed("text/plain", "notes.txt")
        content_type.assert_allowed("application/pdf", "a.pdf")

    def test_without_a_filename_only_the_declared_type_counts(self) -> None:
        content_type.assert_allowed("text/markdown")
        with pytest.raises(InvalidContentTypeError):
            content_type.assert_allowed("application/octet-stream")


class TestSizeLimitValidation:
    def test_within_limit_passes(self) -> None:
        size_limits.assert_within_limit(1024)  # should not raise

    def test_at_exact_limit_passes(self) -> None:
        from app.core.config import settings

        size_limits.assert_within_limit(settings.MAX_UPLOAD_SIZE_BYTES)  # should not raise

    def test_over_limit_raises(self) -> None:
        from app.core.config import settings

        with pytest.raises(UploadSizeExceededError):
            size_limits.assert_within_limit(settings.MAX_UPLOAD_SIZE_BYTES + 1)

    def test_zero_size_raises(self) -> None:
        with pytest.raises(UploadSizeExceededError):
            size_limits.assert_within_limit(0)

    def test_negative_size_raises(self) -> None:
        with pytest.raises(UploadSizeExceededError):
            size_limits.assert_within_limit(-1)
