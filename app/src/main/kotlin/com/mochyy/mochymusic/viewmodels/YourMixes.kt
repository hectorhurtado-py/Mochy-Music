// YourMixes.kt

package com.mochyy.mochymusic.viewmodels

import android.content.Context
import com.mochyy.mochymusic.backend.CatalogBackend
import com.mochyy.mochymusic.backend.ServiceIntegrationBackend
import com.mochyy.mochymusic.db.MusicDatabase
import com.mochyy.mochymusic.importer.ImportMatches
import com.mochyy.mochymusic.importer.ImportSource
import com.mochyy.mochymusic.importer.TrackMatcher
import com.mochyy.mochymusic.module.IntegrationTrack
import com.mochyy.mochymusic.module.ServiceIds
import com.mochyy.mochymusic.module.catalog.SongItem
import com.mochyy.mochymusic.playback.queues.YouTubeQueue
import com.mochyy.mochymusic.utils.ListeningGenres
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeoutOrNull
import java.util.Locale
import kotlin.math.exp

/** one of the "Your mixes" cards on Home: a few of your liked Spotify songs mixed with similar ones */
data class HomeMix(
    val id: String,
    val title: String,
    val subtitle: String,
    val thumbnailUrl: String?,
    val songs: List<SongItem>,
)

/**
 * builds Home's "Your mixes" from the songs you like on Spotify, read through the Spotify module's
 * playlists() and playlistTracks(). liked songs are grouped by artist and by the artist's genre, songs
 * from artists you don't play any more are left out, and each mix is your songs mixed with similar
 * ones from the catalog's radio, with only a couple of songs from any one artist.
 */
class YourMixesBuilder(
    private val context: Context,
    private val database: MusicDatabase,
) {
    private val gate = Semaphore(4)

    private data class ArtistBucket(
        val name: String,
        val tracks: List<IntegrationTrack>,
        val score: Double,
        var genre: String? = null,
    )

    suspend fun build(profile: TasteProfile, hideExplicit: Boolean): List<HomeMix> {
        if (!ServiceIntegrationBackend.isSignedIn(ServiceIds.SPOTIFY)) return emptyList()
        val spotify = ServiceIntegrationBackend.module(ServiceIds.SPOTIFY) ?: return emptyList()

        val likedPlaylist = runCatching { spotify.playlists(limit = 1) }.getOrDefault(emptyList())
            .firstOrNull { it.isLiked } ?: return emptyList()
        val liked = runCatching { spotify.playlistTracks(likedPlaylist) }.getOrDefault(emptyList())
            .filter { it.title.isNotBlank() && it.artist.isNotBlank() }
        if (liked.isEmpty()) return emptyList()

        val buckets = artistBuckets(liked, profile)
        if (buckets.isEmpty()) return emptyList()
        lookUpGenres(buckets)

        val groups = pickGroups(buckets)
        val matcher = if (CatalogBackend.isAvailable.value) {
            TrackMatcher(ImportMatches.get(context), ImportSource.SPOTIFY)
        } else {
            null
        }
        try {
            val used = HashSet<String>()
            val mixes = mutableListOf<HomeMix>()
            for ((index, group) in groups.withIndex()) {
                if (mixes.size >= MAX_MIXES) break
                buildMix(index, group, matcher, profile, hideExplicit, used)?.let { mixes += it }
            }
            return mixes
        } finally {
            matcher?.flush()
        }
    }

    // ---- what you actually listen to -------------------------------------------------------------

    /**
     * groups liked songs by their main artist and scores each artist by how much you play them in Mochy
     * lately, how many of their songs you like, and how recently you liked them. artists you never play
     * and haven't liked anything from in months are dropped, and so is anyone you keep skipping.
     */
    private suspend fun artistBuckets(liked: List<IntegrationTrack>, profile: TasteProfile): List<ArtistBucket> {
        val now = System.currentTimeMillis()
        val events = runCatching { database.eventsSince(now - DAY_MS * LISTEN_WINDOW_DAYS) }.getOrDefault(emptyList())
        val played = HashMap<String, Double>()
        events.forEach { event ->
            val ageDays = (now - event.event.timestamp.toEpochMs()) / DAY_MS.toDouble()
            val weight = exp(-ageDays.coerceAtLeast(0.0) / 21.0)
            event.song.artists.forEach { artist -> played.merge(artist.name.normalized(), weight, Double::plus) }
        }

        val byArtist = liked
            .filter { mainArtist(it).normalized() !in profile.avoidArtists }
            .groupBy { mainArtist(it).normalized() }

        val all = byArtist.mapNotNull { (key, tracks) ->
            if (key.isBlank()) return@mapNotNull null
            val newestLikeDays = tracks.mapNotNull { it.addedAtMs }.maxOrNull()?.let { (now - it) / DAY_MS.toDouble() }
            val playScore = played[key] ?: 0.0
            val recentLike = newestLikeDays != null && newestLikeDays <= RECENT_LIKE_DAYS
            ArtistBucket(
                name = mainArtist(tracks.first()),
                tracks = tracks.sortedByDescending { it.addedAtMs ?: 0L },
                score = playScore * 3.0 +
                    tracks.size.coerceAtMost(10) * 0.5 +
                    (newestLikeDays?.let { exp(-it / 90.0) * 2.0 } ?: 0.0),
            ).takeIf { playScore > 0.0 || recentLike }
        }

        // a fresh install has no play history and spotify may not say when a song was liked: then the most liked artists stand in
        val kept = all.ifEmpty {
            byArtist.entries
                .filter { it.key.isNotBlank() }
                .map { (_, tracks) -> ArtistBucket(mainArtist(tracks.first()), tracks, tracks.size.toDouble()) }
        }
        return kept.sortedByDescending { it.score }.take(MAX_ARTISTS)
    }

    private suspend fun lookUpGenres(buckets: List<ArtistBucket>) = coroutineScope {
        buckets.map { bucket ->
            async(Dispatchers.IO) {
                bucket.genre = gate.withPermit {
                    withTimeoutOrNull(GENRE_TIMEOUT_MS) {
                        runCatching { ListeningGenres.artistGenre(bucket.name) }.getOrNull()
                    }
                }?.trim()?.takeIf { it.isNotEmpty() }
            }
        }.awaitAll()
    }

    // ---- grouping ---------------------------------------------------------------------------------

    private data class MixGroup(val title: String, val artists: List<ArtistBucket>)

    /** one group per genre your top artists share, then single artists without a known genre to fill up to three */
    private fun pickGroups(buckets: List<ArtistBucket>): List<MixGroup> {
        val byGenre = buckets
            .filter { it.genre != null }
            .groupBy { it.genre!!.lowercase(Locale.ROOT) }
            .values
            .sortedByDescending { group -> group.sumOf { it.score } }
            .map { group ->
                val artists = group.sortedByDescending { it.score }.take(ARTISTS_PER_GROUP)
                MixGroup(title = artists.first().genre!!.titleCase(), artists = artists)
            }
        val inGenreGroups = byGenre.flatMap { it.artists }.toSet()
        val byArtist = buckets
            .filter { it !in inGenreGroups }
            .map { MixGroup(title = it.name, artists = listOf(it)) }
        // a couple of spare groups, in case one ends up too short to be a mix
        return (byGenre + byArtist).take(MAX_MIXES + 2)
    }

    // ---- one mix ---------------------------------------------------------------------------------

    private suspend fun buildMix(
        index: Int,
        group: MixGroup,
        matcher: TrackMatcher?,
        profile: TasteProfile,
        hideExplicit: Boolean,
        used: MutableSet<String>,
    ): HomeMix? {
        // your own songs: the newest likes of each artist in the group
        val ownTracks = group.artists.flatMap { it.tracks.take(OWN_PER_ARTIST) }.take(OWN_PER_MIX)
        val own = coroutineScope {
            ownTracks.map { track ->
                async(Dispatchers.IO) {
                    gate.withPermit {
                        runCatching { ServiceHomeProvider.toPlayableSongItem(track, ServiceIds.SPOTIFY, matcher) }.getOrNull()
                    }
                }
            }.awaitAll()
        }.filterNotNull()
            .filter { usable(it, profile, hideExplicit) && it.id !in used }
            .distinctBy { it.id }

        // similar songs: the catalog radio of a few of them
        val seeds = own.filterNot { it.id.startsWith("svc:") }.shuffled().take(RADIO_SEEDS)
        val radio = coroutineScope {
            seeds.map { seed ->
                async(Dispatchers.IO) {
                    gate.withPermit {
                        CatalogBackend.next(YouTubeQueue.radioWatchEndpoint(seed.id)).getOrNull()?.items.orEmpty()
                    }
                }
            }.awaitAll()
        }
        val ownIds = own.mapTo(HashSet()) { it.id }
        val similarPool = interleave(radio)
            .filter { usable(it, profile, hideExplicit) && it.id !in ownIds && it.id !in used }
            .distinctBy { it.id }
        // mostly songs you haven't played yet, so the mix brings something new
        val (heard, unheard) = similarPool.partition { it.id in profile.heard }
        val similar = unheard + heard

        val songs = spread(alternate(own, similar), group)
        if (songs.size < MIN_SONGS) return null
        songs.forEach { used += it.id }

        val names = songs.flatMap { song -> song.artists.take(1).map { it.name } }
            .filter { it.isNotBlank() }
            .distinctBy { it.normalized() }
            .take(3)
        return HomeMix(
            id = "your_mix_${index}_${group.title.normalized().hashCode()}",
            title = "Mix ${group.title}",
            subtitle = names.joinToString(", "),
            thumbnailUrl = own.firstOrNull()?.thumbnail?.takeIf { it.isNotBlank() } ?: songs.first().thumbnail,
            songs = songs,
        )
    }

    /** your song, a similar one, your song... so the mix feels like you but isn't only what you know */
    private fun alternate(own: List<SongItem>, similar: List<SongItem>): List<SongItem> = buildList {
        val a = ArrayDeque(own)
        val b = ArrayDeque(similar)
        while (a.isNotEmpty() || b.isNotEmpty()) {
            a.removeFirstOrNull()?.let(::add)
            b.removeFirstOrNull()?.let(::add)
        }
    }

    /**
     * caps how many songs any artist gets (a bit more for the artists the mix is built on), keeps the
     * mix to its length and moves songs so the same artist doesn't play twice in a row when it can help it
     */
    private fun spread(songs: List<SongItem>, group: MixGroup): List<SongItem> {
        val anchors = group.artists.mapTo(HashSet()) { it.name.normalized() }
        val counts = HashMap<String, Int>()
        val capped = songs.filter { song ->
            val artist = song.artists.firstOrNull()?.name?.normalized() ?: return@filter true
            val cap = if (artist in anchors) MAX_PER_ANCHOR else MAX_PER_ARTIST
            val count = counts.merge(artist, 1, Int::plus) ?: 1
            count <= cap
        }.take(SONGS_PER_MIX)

        val pending = capped.toMutableList()
        val out = mutableListOf<SongItem>()
        while (pending.isNotEmpty()) {
            val last = out.lastOrNull()?.artists?.firstOrNull()?.name?.normalized()
            val nextIndex = pending.indexOfFirst { it.artists.firstOrNull()?.name?.normalized() != last }
            out += pending.removeAt(if (nextIndex >= 0) nextIndex else 0)
        }
        return out
    }

    private fun usable(song: SongItem, profile: TasteProfile, hideExplicit: Boolean): Boolean =
        !song.isVideoSong &&
            !(hideExplicit && song.explicit) &&
            song.id !in profile.avoidSongs &&
            song.artists.none { it.name.normalized() in profile.avoidArtists }

    /** takes from each radio in turn so no single seed fills the mix */
    private fun interleave(lists: List<List<SongItem>>): List<SongItem> = buildList {
        val max = lists.maxOfOrNull { it.size } ?: 0
        for (i in 0 until max) lists.forEach { list -> list.getOrNull(i)?.let(::add) }
    }

    private fun mainArtist(track: IntegrationTrack): String =
        track.artist.split(",", "&", " feat.", " ft.", " x ").firstOrNull()?.trim().orEmpty()

    private fun String.normalized(): String = trim().lowercase(Locale.ROOT)

    private fun String.titleCase(): String =
        split(" ").joinToString(" ") { word -> word.replaceFirstChar { it.titlecase(Locale.ROOT) } }

    private fun java.time.LocalDateTime.toEpochMs(): Long =
        atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli()

    private companion object {
        /** a test run: only three mixes */
        const val MAX_MIXES = 3
        const val MAX_ARTISTS = 18
        const val ARTISTS_PER_GROUP = 4
        const val OWN_PER_ARTIST = 4
        const val OWN_PER_MIX = 12
        const val RADIO_SEEDS = 3
        const val SONGS_PER_MIX = 25
        const val MIN_SONGS = 8
        const val MAX_PER_ANCHOR = 3
        const val MAX_PER_ARTIST = 2
        const val LISTEN_WINDOW_DAYS = 90L
        const val RECENT_LIKE_DAYS = 180.0
        const val GENRE_TIMEOUT_MS = 8_000L
        const val DAY_MS = 86_400_000L
    }
}
