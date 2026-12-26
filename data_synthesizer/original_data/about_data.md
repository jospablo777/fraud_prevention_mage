# Real card payments

`make data` in the root folder downloads `creditcard.csv` into this folder (151 MB) and checks its hash. Git ignores the file. The simulator does not need it: what it uses is already in `calibration.json`.

The [data set](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) has 284,807 card payments made in Europe on two days of September 2013, 492 of them fraud. It was collected by Worldline and the Machine Learning Group of the Université Libre de Bruxelles, and is available under the [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Its authors ask to cite:

> Andrea Dal Pozzolo, Olivier Caelen, Reid A. Johnson and Gianluca Bontempi. Calibrating Probability with Undersampling for Unbalanced Classification. In Symposium on Computational Intelligence and Data Mining (CIDM), IEEE, 2015.
