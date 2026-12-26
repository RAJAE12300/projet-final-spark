from pathlib import Path
import sys

from pyspark.ml.util import JavaMLReader

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tache2" / "projet4_tache2"))
import streaming_detection


def main():
    streaming_detection.PipelineModel.load = classmethod(
        lambda cls, path: JavaMLReader(cls).load(path)
    )
    streaming_detection.main()


if __name__ == "__main__":
    main()
