# SANAD Dataset

## Source
This project uses the SANAD (Single-label Arabic News Articles Dataset)
dataset, available from Mendeley Data:

https://data.mendeley.com/datasets/57zpx667y9/2

## License
The dataset files are licensed under the Creative Commons Attribution 4.0
International (CC BY 4.0) license:

https://creativecommons.org/licenses/by/4.0/

You may share and adapt the dataset with appropriate attribution, a link
to the license, and an indication of any changes made. This project does
not imply endorsement by the original rights holder. Some third-party
content may require additional permission.

## Dataset Description
- Total records after cleaning: 194,299
- Columns: `text`, `label`
- Language: Arabic
- Number of categories: 7

## Category Distribution

| Category | Records |
|---|---:|
| Finance | 45,820 |
| Sports | 44,913 |
| Politics | 24,801 |
| Medical | 23,138 |
| Tech | 23,069 |
| Culture | 18,848 |
| Religion | 13,710 |

## Preprocessing
The dataset was converted from its original text files into CSV format.
Cleaning removed duplicate records and resolved conflicting labels.

- Original records: 195,080
- Records after cleaning: 194,299
- Duplicate texts remaining: 0
- Conflicting labels remaining: 0

## Data Files
The original source files and generated CSV files are not included in
the Git repository. Place the downloaded source files in `data/raw/`
before running the conversion and cleaning scripts.
