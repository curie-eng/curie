# Fixture repository

## Directory map

| Path | Role |
| --- | --- |
| `src` | Unit conversion service |


## Service regression

For the centimeters conversion failure, put the scale constant in
`src/scale.js` and import it from the conversion service. The shared unit
formatter is a separate contract.
