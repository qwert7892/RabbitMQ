import numpy as np


def kramer_method(a1, b1, c1, a2, b2, c2):
    A = np.array([[a1, b1], [a2, b2]], dtype=float)
    B = np.array([c1, c2], dtype=float)

    det_A = np.linalg.det(A)

    if np.isclose(det_A, 0):
        raise DeterminatorIsNull("Определитель равен нулю, метод Крамера не применим.")
    else:
        n = A.shape[0]
        X = np.zeros(n)

        for i in range(n):
            Ai = A.copy()
            Ai[:, i] = B
            X[i] = np.linalg.det(Ai) / det_A

        return X


class DeterminatorIsNull(Exception):
    pass
