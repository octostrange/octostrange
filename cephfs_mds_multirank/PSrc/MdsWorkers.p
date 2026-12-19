// Concurrent worker machines for CephFS Multi-Rank MDS model
// Drives true P interleaving across concurrent MDS operations and async bus deliveries.

machine MdsOpWorker {
  var reply: machine;

  start state Run {
    entry (p: (cluster: MdsCluster, reply: machine, req: tMdsReq)) {
      reply = p.reply;
      send p.cluster, eMdsRunOp, (reply = this, req = p.req);
      goto WaitDone;
    }
  }

  state WaitDone {
    on eMdsOpDone do {
      send reply, eMdsOpDone;
      goto Done;
    }
  }

  state Done {}
}

machine MdsBusWorker {
  var cluster: MdsCluster;
  var reply: machine;
  var stepsLeft: int;

  start state Run {
    entry (p: (cluster: MdsCluster, reply: machine, steps: int)) {
      cluster = p.cluster;
      reply = p.reply;
      stepsLeft = p.steps;
      if (stepsLeft <= 0) {
        send reply, eMdsOpDone;
        goto Done;
      }
      send cluster, eMdsBusStep, (reply = this, idx = -1);
    }

    on eMdsBusStepDone do (didWork: bool) {
      stepsLeft = stepsLeft - 1;
      if (stepsLeft <= 0 || !didWork) {
        send reply, eMdsOpDone;
        goto Done;
      }
      send cluster, eMdsBusStep, (reply = this, idx = -1);
    }
  }

  state Done {}
}
