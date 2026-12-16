"""Build Apptainer invocations for staged files."""

import csv
import io


def mount(path, *, readonly=False):
    value = io.StringIO()
    fields = ["type=bind", f"src={path}", f"dst={path}"]
    if readonly:
        fields.append("ro")
    csv.writer(value, lineterminator="").writerow(fields)
    return value.getvalue()


def invocation(image, work, temporary, environment, command, source_directories=()):
    arguments = ["apptainer", "exec", "--cleanenv", "--no-eval", "--pwd", str(work)]
    for source in sorted(source_directories, key=lambda path: (len(path.parts), str(path))):
        arguments.extend(["--mount", mount(source, readonly=True)])
    arguments.extend(["--mount", mount(work)])
    if temporary is None:
        temporary = environment.get("TMPDIR")
    if temporary is not None:
        arguments.extend(["--mount", mount(temporary)])
        environment["APPTAINERENV_TMPDIR"] = str(temporary)
    return [*arguments, image, "/bin/bash", "-e", "-c", command]
