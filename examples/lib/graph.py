"""The drawing of a dbt project's dependency graph, for chapter 3's figure."""
from lib.figures import ACCENT, INK, MUTED, new_figure

COLUMN = [0, 1.28, 2.24, 3.06, 3.88]   # box centres, spaced by the width of the labels so that every arrow shows


def draw(names, parents, depth):
    """A figure with a box for each source table and model in `names`, and an arrow to each from every one it reads."""
    # The chain of models runs along the top row, starting at the change rows. The dealer's table sits under them, and the
    # source tables that no model here reads come last, with dashed boxes.
    read = {p for ps in parents.values() for p in ps}
    sources = sorted((u for u in names if depth[u] == 0),
                     key=lambda u: (u not in read, names[u] != "raw.reading_changes", names[u]))
    row = {uid: i for i, uid in enumerate(sources)}
    row.update({uid: 0 for uid in names if depth[uid] > 0})

    fig, ax = new_figure(height=2.6)
    ax.set_axis_off()
    ax.set_xlim(-0.56, 4.2)
    ax.set_ylim(len(sources) - 0.5, -1.0)
    ax.text(COLUMN[0], -0.75, "source tables", ha="center", va="center", color=MUTED, fontsize=10)
    ax.text(COLUMN[2], -0.75, "models", ha="center", va="center", color=MUTED, fontsize=10)
    box = {}
    for uid, label in names.items():
        color = ACCENT if label == "refill_list" else (MUTED if depth[uid] == 0 else INK)
        unread = depth[uid] == 0 and uid not in read
        box[uid] = ax.text(COLUMN[depth[uid]], row[uid], label, ha="center", va="center", color=color, fontsize=10,
                           bbox=dict(boxstyle="round,pad=0.35", fc="none", ec=color, lw=0.9, ls="--" if unread else "-"))
    fig.canvas.draw()   # sets each box's size, so that the arrows below can stop at its edge
    for uid in names:
        for p in parents[uid]:
            # Within a row the arrow is straight; from another row it runs along, then turns up into the box.
            path = "arc3" if row[p] == row[uid] else "angle,angleA=0,angleB=90,rad=5"
            ax.annotate("", xy=(COLUMN[depth[uid]], row[uid]), xytext=(COLUMN[depth[p]], row[p]),
                        arrowprops=dict(arrowstyle="->", color=MUTED, lw=1.0, shrinkA=1, shrinkB=1, connectionstyle=path,
                                        patchA=box[p].get_bbox_patch(), patchB=box[uid].get_bbox_patch()))
    return fig
