# Qt for Python / Qt distribution notice

Kafka Workbench's own source remains MIT licensed. Its graphical interface uses
the dynamically loaded PySide6 (PySide6-Essentials) and Shiboken6 bindings and Qt 6
libraries. These are separate upstream projects, not relicensed under MIT.
The distribution uses the LGPL-licensed portions of Qt (LGPL-3.0); individual
components and third-party material have their own applicable notices.

- Qt for Python / Shiboken 6.10.3: https://code.qt.io/cgit/pyside/pyside-setup.git/tag/?h=v6.10.3
- Qt 6.10.3 source archives: https://download.qt.io/archive/qt/6.10/6.10.3/
- Upstream licensing: https://doc.qt.io/qtforpython-6/licenses.html
- Qt licensing obligations: https://www.qt.io/licensing/open-source-lgpl-obligations
- Workbench source and build scripts: https://github.com/salimsaidhemed/kafka-workbench
- GPL-3.0 and LGPL-3.0 license texts accompany this notice.

No restrictions are imposed by Workbench on the exercise of rights under the
upstream LGPL, including reverse engineering for debugging modifications to
the LGPL libraries. The portable folder/installer contains shared Qt
libraries; use the matching architecture and compatible ABI when replacing
them. The one-file Windows executable embeds a distribution of shared
libraries and extracts them at runtime; for user modification, rebuild the
EXE or use the unpacked portable folder.

To rebuild from source, check out the matching release tag (or exact PR head
for test builds), install Python 3.12 and run:
```bash
python -m pip install -r requirements-build.txt
python packaging/build.py
```
For replacement libraries, build/install the desired compatible Qt for Python
and Qt libraries in the build environment, then re-run the packaging command.
The source app can also run directly via `python launcher.py` with compatible
PySide6 and confluent-kafka installed. See the upstream build instructions:
https://doc.qt.io/qtforpython-6/building_from_source/

Before publishing a public binary release, verify the exact bundled Qt module
and dependency inventory, corresponding upstream source availability, full
third-party notices and LGPL replacement/rebuild requirements. The PR test
builds are not a formal license compliance audit.
