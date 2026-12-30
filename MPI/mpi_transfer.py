"""
Practical Work 3 - MPI file transfer.

Run:  mpiexec -np 4 python -m mpi4py mpi_transfer.py <file path>

rank 0       : read the file, split it into (size-1) blocks of ceil(n/w) bytes,
               scatter [None, block1, ..., block_w]
rank 1..w    : save its block as blocks/block_<rank>_<name>
gather       : rank 0 gets the blocks back in rank order, joins them,
               saves rebuilt/<name> and compares the SHA-256 hashes
"""
import hashlib
import os
import sys

from mpi4py import MPI

BLOCK_DIR = "blocks"
OUT_DIR = "rebuilt"


def split(data, workers):
    """ceil(n / w) bytes per block; the last blocks may be short or empty."""
    size = -(-len(data) // workers)          # ceil without floats
    return [data[i * size:(i + 1) * size] for i in range(workers)]


def main():
    comm = MPI.COMM_WORLD
    rank = comm.Get_rank()
    size = comm.Get_size()

    if size < 2:
        if rank == 0:
            print("Need at least 2 processes: mpiexec -np 4 python -m mpi4py mpi_transfer.py <file>")
        return 1
    if len(sys.argv) < 2:
        if rank == 0:
            print("usage: mpiexec -np 4 python -m mpi4py mpi_transfer.py <file path>")
        return 1

    file_path = sys.argv[1]
    name = os.path.basename(file_path)

    if rank == 0:
        with open(file_path, "rb") as f:
            data = f.read()
        blocks = [None] + split(data, size - 1)   # exactly `size` items, rank 0 gets None
        print(f"[rank 0] {name}: {len(data)} bytes -> {size - 1} blocks of <= {-(-len(data) // (size - 1))} bytes")
    else:
        blocks = None

    # every process must call scatter: it is a collective operation
    block = comm.scatter(blocks, root=0)

    if rank != 0:
        os.makedirs(BLOCK_DIR, exist_ok=True)
        block_path = os.path.join(BLOCK_DIR, f"block_{rank}_{name}")   # one file per rank
        with open(block_path, "wb") as f:
            f.write(block)
        print(f"[rank {rank}] received {len(block)} bytes -> {block_path}")

    all_blocks = comm.gather(block, root=0)          # comes back in rank order

    if rank == 0:
        rebuilt = b"".join(all_blocks[1:])            # skip rank 0's None
        os.makedirs(OUT_DIR, exist_ok=True)
        out_path = os.path.join(OUT_DIR, name)
        with open(out_path, "wb") as f:
            f.write(rebuilt)
        with open(out_path, "rb") as f:               # hash the SAVED file
            rebuilt_hash = hashlib.sha256(f.read()).hexdigest()
        original_hash = hashlib.sha256(data).hexdigest()
        sizes = [len(b) for b in all_blocks[1:]]
        print(f"[rank 0] block sizes {sizes}, total {sum(sizes)} / {len(data)} bytes")
        print(f"[rank 0] original SHA-256: {original_hash}")
        print(f"[rank 0] rebuilt  SHA-256: {rebuilt_hash}")
        print(f"[rank 0] {'OK' if rebuilt_hash == original_hash else 'ERROR'}: {out_path}")
        return 0 if rebuilt_hash == original_hash else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
