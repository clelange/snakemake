.. _executors:

======================
Using executor plugins
======================

By default, Snakemake will run all rules locally. For distributed computing, i.e. on a cluster or in the cloud, Snakemake offers an interface for so-called executor plugins (as of version 8.0.0 and onward). 

To set up Snakemake for distributed execution on your compute environment, first navigate to the `Snakemake plugin catalog <https://snakemake.github.io/snakemake-plugin-catalog/>`_. Locate an executor suitable for your cluster/cloud environment and follow its respective installation instructions.

.. admonition:: No fitting executor?
   :class: note

   In this case you may check out the `generic cluster executor plugin <https://snakemake.github.io/snakemake-plugin-catalog/plugins/executor/cluster-generic.html>`_ and configure it with your compute environment's submission and status check commands.
   Or - even better - you can use `Snakedeploy <https://snakedeploy.readthedocs.io/en/stable/snakemake_developers/scaffold_snakemake_plugins.html>`_ to set up a base package structure for `creating your own executor plugin <https://snakemake.github.io/snakemake-plugin-catalog/index.html#create-new-plugins>`_. 

Depending on your compute environment you may also need to install a :ref:`storage plugin <storage-support>` (e.g. in order to use S3 for input and output files, or in order to efficiently use a shared network filesystem).

To run a workflow using the executor, use the ``--executor`` parameter:

.. code-block:: console

   $ snakemake --executor <executor name> # e.g. 'slurm', 'htcondor' ...

Or, in case you're also using a storage plugin:

.. code-block:: console

   $ snakemake --executor <executor name> --default-storage-provider <storage provider name>


Executor plugins usually add new command line parameters and resources specific to the compute environment they interact with (for example, the slurm executor plugin allows to set cluster partitions as a resource or from command line). To learn more about these parameters, consult the executor plugins documentation on their respective `catalog page <https://snakemake.github.io/snakemake-plugin-catalog/>`_.  In addition, these parameters will also be displayed when running ``snakemake --help``.

The cluster or cloud specific configuration will entail lots of command line options to be chosen and set - consider combining and persisting them as a :ref:`profile <executing-profiles>`.

Experimental detach/attach
--------------------------

Snakemake can experimentally detach from jobs submitted through a non-local executor via ``--detach`` and later resume control via ``--attach``.
Both options require workflow directory locking, a job limit (``--jobs``), and an executor that implements detach and attach hooks and registers external job IDs with Snakemake.
Run without ``--immediate-submit``, ``--ignore-incomplete``, ``--dry-run``, or ``--touch``.
Run standalone commands such as ``--unlock``, ``--delete-all-output``, or ``--dag`` separately from detach and attach.

With ``--detach``, Snakemake submits the first batch of ready non-local jobs selected by the scheduler and exits without cancelling them.
The job and resource limits apply to this batch, and each selected job must declare outputs.
Ready jobs beyond those limits and runnable local jobs can execute after a later ``--attach``.
If no non-local job is currently runnable, detach fails without creating a detached session.

Use ``--attach`` from the same workflow directory with the same persistence backend, executor, targets, configuration, and relevant executor settings that were used for detach.
An explicit ``--attach`` overrides ``detach: true`` in a profile.
Detach accepts ``--rerun-incomplete``, but attach rejects it. Disable ``rerun-incomplete`` in any profile used for attach.
Snakemake expands completed checkpoints and checks every outstanding job before adopting any of them.
Each job must still be present and ready to run. Snakemake compares its input paths, serializable parameters, expanded shell command and recorded rule code with the submission.
If any of these have changed, or an input producer needs to run again, attach stops and preserves the session. Restore the submitted workflow and inputs, then retry.
Snakemake adopts jobs that completed while detached, including jobs discovered through a checkpoint, and continues scheduling the remaining work.
The workflow's ``onstart`` hook runs at most once across detach and subsequent attach attempts. Passing ``--no-hooks`` on detach also skips the start hook on attach.
To generate a report after the workflow finishes, pass ``--report report.html --report-after-run`` on the completing ``--attach`` invocation.
An ordinary run using the same persistence backend and database can execute unrelated jobs in the same directory.
It can read a detached job's inputs and leaves shared ``temp()`` inputs in place. It must wait to write those inputs or to read or write the job's outputs.
For local files, ownership covers paths inside an owned directory, paths reached through a symlink to a parent directory, and both a symlink input and its resolved target.
Standalone ``--delete-all-output`` and ``--delete-temp-output`` check the entire deletion set. If any file is claimed by the session, the command exits before deleting any files. Add ``--dry-run`` to preview the deletion set.
Use ``--attach`` to finish the detached jobs before switching persistence backends or databases.

After a controller interruption, use ``--attach`` to resume from the recorded external job IDs and postprocessing progress.
Snakemake keeps the claims on submitted jobs when cancellation is unconfirmed. Reattaching restores each job's attempt number and applies the retry limit from the current rule or invocation.
If you used ``--retries`` on detach, repeat that setting on attach to retain the same retry limit.
An attached controller also records new remote jobs without declared outputs, so it can resume monitoring them after another interruption.
If the controller stopped before it recorded an external ID, or the session predates job ownership tracking, verify with the executor that the affected jobs have stopped before clearing the session record.
Both backends publish ``.snakemake/detached-run-owner.json`` so other invocations in the workdir can identify an active session.
File persistence stores the session in ``.snakemake/detached-run.json`` and individual job updates in the ``detached-jobs-<job_epoch>`` directory next to it.
Database persistence uses the ``snakemake_detached_runs`` and ``snakemake_detached_jobs`` tables. Each job update records its external ID or postprocessing progress independently.

When upgrading with a detached session in a custom database, resume it using its original database URL before starting other workflows in that directory.
Older sessions that record outputs alone can still be attached. Finish attaching before starting another writer.
For sessions created before submission provenance was recorded, use the original workflow and parameter values. Snakemake can only compare values saved at submission.
If manual recovery is necessary, first verify with the executor that all outstanding jobs have stopped. Clear the affected session and its job updates, then remove its workdir owner marker.
After an interruption, stop all Snakemake controllers using the workflow directory before running ``--unlock``. It clears locks for the whole directory, including those held by unrelated workflows.
Run ``--unlock`` with the original persistence backend and, for a custom database, the original database URL.
If cleanup fails while the completed session record still exists, run ``--attach`` again to finish cleanup without submitting or adopting jobs.
If cleanup already removed the session record, ``--attach`` reports that no detached execution is registered. Check the failed cleanup step for leftover job updates.
If Snakemake reports that an ``onsuccess`` hook may have run, check which actions completed. Finish any remaining work, then run ``--attach --no-hooks`` to close the session. This avoids repeating actions such as publishing a result or sending a notification.
If an attached external job reaches terminal failure, Snakemake keeps the failed session for diagnostics. Recover the incomplete jobs normally, for example with ``--rerun-incomplete``, before starting another detached run.

Executor plugins must be able to query an external job after the original Snakemake process exits.
The planned ``snakemake-executor-plugin-cluster-generic`` integration therefore requires a configured status command; marker-file-only attachment is not part of the initial implementation.
