from setuptools import setup, find_packages

setup(
    name="stream-processing",
    version="0.1.0",
    description="A stream processing framework inspired by Zomato's data platform architecture",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[
        "pyyaml>=6.0",
    ],
)
