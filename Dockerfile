# Apify Actor image for "Research Paper Monitor — arXiv + PubMed Unified Search & Only-New Alerts".
# Official Apify base image with Python 3.14 preinstalled.
FROM apify/actor-python:3.14

# Install dependencies first so Docker layer caching keeps quick rebuilds fast.
COPY --chown=myuser:myuser requirements.txt ./

RUN echo "Python version:" \
 && python --version \
 && echo "Pip version:" \
 && pip --version \
 && echo "Installing dependencies:" \
 && pip install -r requirements.txt \
 && echo "All installed Python packages:" \
 && pip freeze

# Copy the Actor source (src/, .actor/, README, ...).
COPY --chown=myuser:myuser . ./

# Fail the build early if the source does not compile.
RUN python -m compileall -q src/

# Launch the Actor.
CMD ["python", "-m", "src"]
