"""Collect native libraries from Confluent's wheel, including Windows .libs."""
from PyInstaller.utils.hooks import collect_dynamic_libs, collect_delvewheel_libs_directory
binaries = collect_dynamic_libs("confluent_kafka")
datas, binaries = collect_delvewheel_libs_directory("confluent_kafka", binaries=binaries)
