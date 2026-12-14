from sklearn.ensemble import IsolationForest

TRAIN_SIZE = 200       # events used to learn what "normal" looks like
CONTAMINATION = 0.03   # our guess: about 3% of events are unusual

model = IsolationForest(contamination=CONTAMINATION, random_state=42)
training_rows = []
is_trained = False

previous_price = {}    # symbol -> last price


def is_anomaly(symbol, price, volume):
    """Return True if the model finds this event unusual."""
    global is_trained

    previous = previous_price.get(symbol)
    previous_price[symbol] = price
    if previous is None:
        return False

    row = [(price - previous) / previous, volume]  # the two features

    if not is_trained:
        training_rows.append(row)
        if len(training_rows) == TRAIN_SIZE:
            model.fit(training_rows)
            is_trained = True
            print("Isolation Forest trained")
        return False

    return bool(model.predict([row])[0] == -1)  # -1 means unusual