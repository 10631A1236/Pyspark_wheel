"""
Setup configuration for Wheel Spark application
"""

from setuptools import setup, find_packages

# Read version from version.txt
with open('version.txt', 'r') as version_file:
    version = version_file.read().strip()

# Read requirements
with open('requirements.txt', 'r') as req_file:
    requirements = [line.strip() for line in req_file if line.strip() and not line.startswith('#')]

setup(
    name='wheel-spark',
    version=version,
    description='Wheel Product PySpark ETL Jobs',
    author='Data Engineering Team',
    author_email='data-eng@example.com',
    packages=find_packages(where='src'),
    package_dir={'': 'src'},
    install_requires=requirements,
    python_requires='>=3.7',
    classifiers=[
        'Development Status :: 4 - Beta',
        'Intended Audience :: Developers',
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.7',
        'Programming Language :: Python :: 3.8',
        'Programming Language :: Python :: 3.9',
        'Programming Language :: Python :: 3.10',
    ],
    entry_points={
        'console_scripts': [
            'wheel-etl=sample_job:main',
        ],
    },
    zip_safe=False,
    include_package_data=True,
)

