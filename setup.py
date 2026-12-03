# Only declares the Cython extension; project metadata lives in pyproject.toml.
from Cython.Build import cythonize
from setuptools import Extension, setup

setup(
    ext_modules=cythonize(
        [Extension("fastmarc.reader", ["fastmarc/reader.pyx"], extra_compile_args=["-O3"])],
        compiler_directives={"language_level": 3},
    ),
)
